const test = require('node:test');
const assert = require('node:assert/strict');
const { mergeCPUReport, publishCPUReport } = require('./benchmark-comment.cjs');
test('CPU publication preserves current GPU sections below CPU results', () => {
  const section = '<!-- dagger-gpu-benchmarks:pipeline:abc -->\nGPU results\n<!-- /dagger-gpu-benchmarks:pipeline -->';
  const body = mergeCPUReport('<!-- dagger-benchmarks -->\nCPU results', section, 'abc');
  assert.ok(body.includes('<!-- dagger-benchmark-head:abc -->'));
  assert.ok(body.indexOf('CPU results') < body.indexOf('GPU results'));
  assert.ok(!mergeCPUReport('<!-- dagger-benchmarks -->\nCPU results', section, 'new').includes('GPU results'));
});
test('CPU result stays within comment limit', () => {
  const section = '<!-- dagger-gpu-benchmarks:pipeline:abc -->' + 'x'.repeat(1000) + '<!-- /dagger-gpu-benchmarks:pipeline -->';
  assert.ok(mergeCPUReport('<!-- dagger-benchmarks -->' + 'c'.repeat(59500), section, 'abc').length <= 60000);
});

const repo = { owner: 'JuliaParallel', repo: 'Dagger.jl' };
const run = {
  head_repository: { id: 42, owner: { login: 'fork-owner' } },
  head_branch: 'feature/benchmarks', head_sha: 'abc', pull_requests: [],
};
const pull = { number: 799, state: 'open', head: { sha: 'abc', ref: 'feature/benchmarks', repo: { id: 42 } } };
const report = '<!-- dagger-benchmarks -->\nCPU results';

function mockGitHub({ pulls = [pull], current = pull, comments = [] } = {}) {
  const writes = [];
  const listPulls = async params => {
    assert.deepEqual(params, { ...repo, state: 'open', head: 'fork-owner:feature/benchmarks' });
    return pulls;
  };
  const listComments = async params => {
    assert.deepEqual(params, { ...repo, issue_number: 799 });
    return comments;
  };
  const get = async params => {
    assert.deepEqual(params, { ...repo, pull_number: 799 });
    return { data: current };
  };
  const rest = {
    pulls: { list: listPulls, get },
    issues: {
      listComments,
      createComment: async params => writes.push(['create', params]),
      updateComment: async params => writes.push(['update', params]),
    },
  };
  return { github: { rest, paginate: (call, params) => call(params) }, writes };
}

test('finds a fork PR even when the run payload has no linked PRs', async () => {
  const { github, writes } = mockGitHub({
    pulls: [{ ...pull, number: 800, head: { ...pull.head, repo: { id: 43 } } }, pull],
    comments: [{ id: 2, user: { login: 'contributor' }, body: report }],
  });
  assert.equal(await publishCPUReport(github, repo, run, report), true);
  assert.deepEqual(writes, [['create', { ...repo, issue_number: 799, body: mergeCPUReport(report, null, 'abc') }]]);
});

test('uses linked PRs to disambiguate and updates the existing bot comment', async () => {
  const gpu = '<!-- dagger-gpu-benchmarks:pipeline:abc -->\nGPU results\n<!-- /dagger-gpu-benchmarks:pipeline -->';
  const { github, writes } = mockGitHub({
    pulls: [pull, { ...pull, number: 800 }],
    comments: [{ id: 9, user: { login: 'github-actions[bot]' }, body: `${report}\n\n${gpu}` }],
  });
  assert.equal(await publishCPUReport(github, repo, { ...run, pull_requests: [{ number: 799 }] }, report), true);
  assert.deepEqual(writes, [['update', { ...repo, comment_id: 9, body: mergeCPUReport(report, gpu, 'abc') }]]);
});

test('skips stale, closed and ambiguous PRs', async () => {
  for (const fixture of [
    { current: { ...pull, head: { ...pull.head, sha: 'new' } } },
    { current: { ...pull, state: 'closed' } },
    { pulls: [pull, { ...pull, number: 800 }] },
    { pulls: [] },
  ]) {
    const { github, writes } = mockGitHub(fixture);
    assert.equal(await publishCPUReport(github, repo, run, report), false);
    assert.deepEqual(writes, []);
  }
});

test('identical CPU results do not rewrite the bot comment', async () => {
  const body = mergeCPUReport(report, null, 'abc');
  const { github, writes } = mockGitHub({ comments: [{ id: 9, user: { login: 'github-actions[bot]' }, body }] });
  assert.equal(await publishCPUReport(github, repo, run, report), true);
  assert.deepEqual(writes, []);
});

test('published reports identify the run attempt and remain idempotent', async () => {
  const identified = { ...run, id: 123, run_attempt: 2 };
  const first = mockGitHub();
  assert.equal(await publishCPUReport(first.github, repo, identified, report), true);
  const body = first.writes[0][1].body;
  assert.ok(body.includes('<!-- dagger-benchmark-run:123:2 -->'));
  const second = mockGitHub({ comments: [{ id: 9, user: { login: 'github-actions[bot]' }, body }] });
  assert.equal(await publishCPUReport(second.github, repo, identified, report), true);
  assert.deepEqual(second.writes, []);
});
