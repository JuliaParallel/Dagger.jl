const test = require('node:test');
const assert = require('node:assert/strict');
const { resolveBenchmarkRun } = require('./benchmark-run.cjs');

const repo = { owner: 'JuliaParallel', repo: 'Dagger.jl' };
const run = {
  id: 46687686156, path: '.github/workflows/CI.yml', event: 'pull_request',
  status: 'in_progress', conclusion: null, head_sha: 'abc', head_branch: 'fix',
  head_repository: { id: 42, owner: { login: 'author' } }, pull_requests: [],
};
const pull = { number: 858, state: 'open', head: { sha: 'abc', ref: 'fix', repo: { id: 42 } } };
const summary = { name: 'Benchmarks (combined summary)', status: 'completed', conclusion: 'success' };
function mock({ currentRun = run, pulls = [pull], jobs = [summary], count = jobs.length } = {}) {
  const calls = [];
  const rest = {
    actions: {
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
