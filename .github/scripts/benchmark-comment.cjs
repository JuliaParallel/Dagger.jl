const { marker, maxReportBytes } = require('./benchmark-report.cjs');

function mergeCPUReport(body, existing, head) {
  body = body.replace(marker, `${marker}\n<!-- dagger-benchmark-head:${head} -->`);
  const sections = existing?.match(/<!-- dagger-gpu-benchmarks:[^:]+:[^ ]+ -->[\s\S]*?<!-- \/dagger-gpu-benchmarks:[^ ]+ -->/g) ?? [];
  for (const section of sections) {
    if (section.split('\n')[0].endsWith(`:${head} -->`) &&
        Buffer.byteLength(body) + Buffer.byteLength(section) + 2 <= maxReportBytes) {
      body += `\n\n${section}`;
    }
  }
  return body;
}

async function findCurrentPull(github, repo, run) {
  const { head_repository: source, head_branch: branch, head_sha: sha, pull_requests: linked } = run;
  if (!source?.owner?.login || !branch || !sha) return null;

  // Fork runs can omit pull_requests. Resolve the target from GitHub's
  // repository, branch and SHA metadata, avoiding ambiguous matches.
  const matchesHead = pr => pr.state === 'open' && pr.head.sha === sha &&
    pr.head.repo?.id === source.id && pr.head.ref === branch;
  const pulls = await github.paginate(github.rest.pulls.list, {
    ...repo, state: 'open', head: `${source.owner.login}:${branch}`,
  });
  const matches = pulls.filter(pr => matchesHead(pr) &&
    (!linked?.length || linked.some(ref => ref.number === pr.number)));
  return matches.length === 1 ? matches[0] : null;
}

async function publishCPUReport(github, repo, run, report) {
  const pull = await findCurrentPull(github, repo, run);
  if (!pull) return false;
  const { head_repository: source, head_branch: branch, head_sha: sha } = run;
  const matchesHead = pr => pr.state === 'open' && pr.head.sha === sha &&
    pr.head.repo?.id === source.id && pr.head.ref === branch;
  const issue_number = pull.number;
  const comments = await github.paginate(github.rest.issues.listComments, { ...repo, issue_number });
  const existing = comments.find(c => c.user?.login === 'github-actions[bot]' && c.body?.startsWith(marker));
  const { data: current } = await github.rest.pulls.get({ ...repo, pull_number: issue_number });
  if (!matchesHead(current)) return false;

  let body = mergeCPUReport(report, existing?.body, sha);
  if (Number.isSafeInteger(run.id) && run.id > 0 && Number.isSafeInteger(run.run_attempt) && run.run_attempt > 0) {
    body = body.replace(marker, `${marker}\n<!-- dagger-benchmark-run:${run.id}:${run.run_attempt} -->`);
  }
  if (existing?.body === body) return true;
  if (existing) {
    await github.rest.issues.updateComment({ ...repo, comment_id: existing.id, body });
  } else {
    await github.rest.issues.createComment({ ...repo, issue_number, body });
  }
  return true;
}

module.exports = { mergeCPUReport, findCurrentPull, publishCPUReport };
