const { findCurrentPull } = require('./benchmark-comment.cjs');
const { marker } = require('./benchmark-report.cjs');

const workflowPath = '.github/workflows/CI.yml';
const summaryJob = 'Benchmarks (combined summary)';

// Query GitHub's run metadata, never a caller-supplied artifact/source location.
// A completed benchmark summary need not mean the rest of CI has finished.
async function resolveBenchmarkRun(github, repo, runId) {
  if (!/^[1-9]\d*$/.test(String(runId)) || !Number.isSafeInteger(Number(runId))) {
    throw new Error('Expected a positive workflow run ID');
  }
  const { data: run } = await github.rest.actions.getWorkflowRun({ ...repo, run_id: Number(runId) });
  if (run.path !== workflowPath || run.event !== 'pull_request' || run.conclusion === 'cancelled') return null;
  if (!await findCurrentPull(github, repo, run)) return null;
  const { data } = await github.rest.actions.listJobsForWorkflowRun({
    ...repo, run_id: run.id, filter: 'latest', per_page: 100,
  });
  // Fail closed if CI outgrows this bound instead of trusting a partial list.
  if (data.total_count > 100) throw new Error('CI job listing exceeds the recovery bound');
  const summary = data.jobs.find(job => job.name === summaryJob);
  if (!summary || summary.status !== 'completed' || ['cancelled', 'skipped'].includes(summary.conclusion)) return null;
  const { data: artifacts } = await github.rest.actions.listWorkflowRunArtifacts({
    ...repo, run_id: run.id, per_page: 100,
  });
  if (artifacts.total_count > 100) throw new Error('CI artifact listing exceeds the recovery bound');
  if (!artifacts.artifacts.some(artifact => !artifact.expired &&
      /^benchmark-results-(default|distributed|distributed-threads|mpi|mpi-threads)-(array|linalg|sparse|stencil)$/.test(artifact.name))) return null;
  return run;
}

// At most 100 recent runs/open PRs and 10 candidate inspections per tick.
// Rotate the inspection window so an unfinished old run cannot starve peers.
// Older runs and busy threads remain recoverable through explicit dispatch.
async function discoverBenchmarkRun(github, repo, now = Date.now()) {
  const { data: { workflow_runs: runs } } = await github.rest.actions.listWorkflowRuns({
    ...repo, workflow_id: 'CI.yml', event: 'pull_request', per_page: 100,
  });
  const { data: pulls } = await github.rest.pulls.list({ ...repo, state: 'open', per_page: 100 });
  const seenHeads = new Set();
  const candidates = runs.filter(run => run.path === workflowPath && run.event === 'pull_request' &&
    run.conclusion !== 'cancelled' && run.head_repository?.id &&
    pulls.filter(pr => pr.state === 'open' && pr.head.sha === run.head_sha &&
      pr.head.repo?.id === run.head_repository.id && pr.head.ref === run.head_branch).length === 1)
    .sort((a, b) => b.id - a.id)
    .filter(run => {
      const key = JSON.stringify([run.head_repository.id, run.head_branch, run.head_sha]);
      if (seenHeads.has(key)) return false;
      seenHeads.add(key);
      return true;
    })
    .sort((a, b) => a.id - b.id);
  if (!candidates.length) return null;
  const limit = Math.min(10, candidates.length);
  const start = Math.floor(now / 300000) % candidates.length;
  for (let index = 0; index < limit; index++) {
    const candidate = candidates[(start + index) % candidates.length];
    const pull = pulls.find(pr => pr.head.sha === candidate.head_sha &&
      pr.head.repo?.id === candidate.head_repository.id && pr.head.ref === candidate.head_branch);
    const { data: comments } = await github.rest.issues.listComments({
      ...repo, issue_number: pull.number, per_page: 100,
    });
    // Do not repeatedly select an identical published run or trust a partial
    // comment inventory. The explicit dispatch path has no discovery window.
    if (comments.length === 100 || comments.some(comment =>
      comment.user?.login === 'github-actions[bot]' && comment.body?.startsWith(marker) &&
      comment.body.includes(`<!-- dagger-benchmark-head:${candidate.head_sha} -->`) &&
      comment.body.includes(`<!-- dagger-benchmark-run:${candidate.id}:${candidate.run_attempt} -->`) &&
      comment.body.includes(`](${candidate.html_url})`))) continue;
    const ready = await resolveBenchmarkRun(github, repo, candidate.id);
    if (ready) return ready;
  }
  return null;
}

module.exports = { resolveBenchmarkRun, discoverBenchmarkRun };
