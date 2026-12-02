const test = require('node:test');
const assert = require('node:assert/strict');
const { resolveBenchmarkRun, discoverBenchmarkRun } = require('./benchmark-run.cjs');

const repo = { owner: 'JuliaParallel', repo: 'Dagger.jl' };
const run = {
  id: 46687686156, run_attempt: 1, path: '.github/workflows/CI.yml', event: 'pull_request',
  status: 'in_progress', conclusion: null, head_sha: 'abc', head_branch: 'fix',
  html_url: 'https://github.com/JuliaParallel/Dagger.jl/actions/runs/46687686156',
  head_repository: { id: 42, owner: { login: 'author' } }, pull_requests: [],
};
const pull = { number: 858, state: 'open', head: { sha: 'abc', ref: 'fix', repo: { id: 42 } } };
const summary = { name: 'Benchmarks (combined summary)', status: 'completed', conclusion: 'success' };
function mock({ currentRun = run, pulls = [pull], jobs = [summary], count = jobs.length, artifacts = [{ name: 'benchmark-results-default-array', expired: false }] } = {}) {
  const calls = [];
  const rest = {
    actions: {
      listWorkflowRunArtifacts: async params => ({ data: { total_count: artifacts.length, artifacts } }),
      getWorkflowRun: async params => { calls.push(['run', params]); return { data: currentRun }; },
      listJobsForWorkflowRun: async params => { calls.push(['jobs', params]); return { data: { total_count: count, jobs } }; },
    },
    pulls: { list: async params => { calls.push(['pulls', params]); return pulls; } },
  };
  return { github: { rest, paginate: (fn, params) => fn(params) }, calls };
}

test('benchmark completion is sufficient while unrelated macOS remains queued', async () => {
  const { github, calls } = mock({ jobs: [summary, { name: 'macOS', status: 'queued' }] });
  assert.equal(await resolveBenchmarkRun(github, repo, String(run.id)), run);
  assert.deepEqual(calls.find(([name]) => name === 'jobs')[1], { ...repo, run_id: run.id, filter: 'latest', per_page: 100 });
});

test('a failed benchmark summary can publish its actual failures', async () => {
  const { github } = mock({ jobs: [{ ...summary, conclusion: 'failure' }] });
  assert.equal(await resolveBenchmarkRun(github, repo, run.id), run);
});

test('incomplete, skipped or cancelled summaries cannot publish', async () => {
  for (const jobs of [[], [{ ...summary, status: 'in_progress' }],
    [{ ...summary, conclusion: 'cancelled' }], [{ ...summary, conclusion: 'skipped' }]]) {
    assert.equal(await resolveBenchmarkRun(mock({ jobs }).github, repo, run.id), null);
  }
});

test('wrong workflows, non-PR runs and cancelled runs stop before artifact/job lookup', async () => {
  for (const patch of [{ path: '.github/workflows/other.yml' }, { event: 'push' }, { conclusion: 'cancelled' }]) {
    const { github, calls } = mock({ currentRun: { ...run, ...patch } });
    assert.equal(await resolveBenchmarkRun(github, repo, run.id), null);
    assert.deepEqual(calls.map(([name]) => name), ['run']);
  }
});

test('closed, moved, foreign and ambiguous PR heads cannot select artifacts', async () => {
  for (const pulls of [[], [{ ...pull, state: 'closed' }],
    [{ ...pull, head: { ...pull.head, sha: 'new' } }],
    [{ ...pull, head: { ...pull.head, repo: { id: 77 } } }], [pull, { ...pull, number: 859 }]]) {
    const { github, calls } = mock({ pulls });
    assert.equal(await resolveBenchmarkRun(github, repo, run.id), null);
    assert.ok(!calls.some(([name]) => name === 'jobs'));
  }
});

test('invalid run IDs and truncated job inventories fail closed', async () => {
  for (const id of ['0', '-1', '1.5', 'x', '1;echo wrong', '9007199254740992']) {
    const { github, calls } = mock();
    await assert.rejects(resolveBenchmarkRun(github, repo, id), /positive workflow run ID/);
    assert.equal(calls.length, 0);
  }
  await assert.rejects(resolveBenchmarkRun(mock({ count: 101 }).github, repo, run.id), /listing exceeds/);
});

test('expired, absent and unrelated artifacts are not ready results', async () => {
  for (const artifacts of [[], [{ name: 'benchmark-results-default-array', expired: true }], [{ name: 'other', expired: false }]]) {
    assert.equal(await resolveBenchmarkRun(mock({ artifacts }).github, repo, run.id), null);
  }
});

function recoveryMock({ runs = [run], pulls = [pull], comments = [], ready = new Set([run.id]) } = {}) {
  const { github, calls } = mock({ pulls });
  github.rest.pulls.list = async () => ({ data: pulls });
  github.paginate = async (fn, params) => { const result = await fn(params); return result.data ?? result; };
  github.rest.actions.listWorkflowRuns = async params => {
    assert.deepEqual(params, { ...repo, workflow_id: 'CI.yml', event: 'pull_request', per_page: 100 });
    return { data: { workflow_runs: runs } };
  };
  github.rest.actions.getWorkflowRun = async ({ run_id }) => {
    calls.push(['run', run_id]); return { data: runs.find(candidate => candidate.id === run_id) };
  };
  github.rest.actions.listJobsForWorkflowRun = async ({ run_id }) => ({ data: {
    total_count: 1, jobs: [{ ...summary, status: ready.has(run_id) ? 'completed' : 'in_progress' }],
  } });
  github.rest.issues = { listComments: async params => {
    calls.push(['comments', params]); return { data: comments };
  } };
  return { github, calls };
}

test('scheduled recovery selects benchmark-ready CI while other jobs remain running', async () => {
  const { github, calls } = recoveryMock();
  assert.equal(await discoverBenchmarkRun(github, repo, 0), run);
  assert.equal(calls.filter(([name]) => name === 'run').length, 1);
});

test('scheduled discovery skips already-published bot reports and full comment pages', async () => {
  for (const comments of [Array(100).fill({}), [{ user: { login: 'github-actions[bot]' },
    body: `<!-- dagger-benchmarks -->\n<!-- dagger-benchmark-head:abc -->\n<!-- dagger-benchmark-run:46687686156:1 -->\n[Full results](${run.html_url})` }]]) {
    const { github, calls } = recoveryMock({ comments });
    assert.equal(await discoverBenchmarkRun(github, repo, 0), null);
    assert.ok(!calls.some(([name]) => name === 'run'));
  }
});

test('a contributor cannot suppress recovery by spoofing a report marker', async () => {
  const { github } = recoveryMock({ comments: [{ user: { login: 'contributor' },
    body: `<!-- dagger-benchmarks -->\n<!-- dagger-benchmark-head:abc -->\n<!-- dagger-benchmark-run:46687686156:1 -->\n[Full results](${run.html_url})` }] });
  assert.equal(await discoverBenchmarkRun(github, repo, 0), run);
});

test('discovery is bounded and rotates past unfinished runs', async () => {
  const runs = Array.from({ length: 15 }, (_, index) => ({ ...run, id: 100 + index,
    head_sha: `sha-${index}`, head_branch: `fix-${index}`,
    html_url: `https://github.com/JuliaParallel/Dagger.jl/actions/runs/${100 + index}` }));
  const pulls = runs.map((candidate, index) => ({ ...pull, number: 900 + index,
    head: { ...pull.head, sha: candidate.head_sha, ref: candidate.head_branch } }));
  const { github, calls } = recoveryMock({ runs, pulls, ready: new Set([110]) });
  assert.equal(await discoverBenchmarkRun(github, repo, 0), null);
  assert.equal(calls.filter(([name]) => name === 'run').length, 10);
  assert.equal((await discoverBenchmarkRun(github, repo, 300000)).id, 110);
});

test('discovery filters cancelled, moved and foreign heads before inspection', async () => {
  const runs = [{ ...run, conclusion: 'cancelled' }, { ...run, head_sha: 'old' },
    { ...run, head_repository: { id: 80 } }];
  const { github, calls } = recoveryMock({ runs });
  assert.equal(await discoverBenchmarkRun(github, repo, 0), null);
  assert.equal(calls.length, 0);
});


test('scheduled recovery never replaces a newer same-head report with an older run', async () => {
  const newer = { ...run, id: run.id + 1, html_url: run.html_url + '1' };
  const { github, calls } = recoveryMock({ runs: [run, newer], ready: new Set([newer.id]) });
  assert.equal((await discoverBenchmarkRun(github, repo, 0)).id, newer.id);
  assert.deepEqual(calls.filter(([name]) => name === 'run').map(([, id]) => id), [newer.id]);
});


test('a new attempt of the same run is not suppressed by its previous report', async () => {
  const repeated = { ...run, run_attempt: 2 };
  const { github } = recoveryMock({ runs: [repeated], comments: [{ user: { login: 'github-actions[bot]' },
    body: `<!-- dagger-benchmarks -->\n<!-- dagger-benchmark-head:abc -->\n<!-- dagger-benchmark-run:${run.id}:1 -->\n[Full results](${run.html_url})` }] });
  assert.equal((await discoverBenchmarkRun(github, repo, 0)).run_attempt, 2);
});
