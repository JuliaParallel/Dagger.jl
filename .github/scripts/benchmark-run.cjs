const { findCurrentPull } = require('./benchmark-comment.cjs');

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
  return run;
}

module.exports = { resolveBenchmarkRun };
