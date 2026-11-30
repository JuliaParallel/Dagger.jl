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

async function publishCPUReport(github, repo, run, report) {
  const { head_repository: source, head_branch: branch, head_sha: sha, pull_requests: linked } = run;
  if (!source?.owner?.login || !branch || !sha) return false;

  // Fork runs can omit pull_requests. Resolve the target from GitHub's
  // repository, branch and SHA metadata, avoiding ambiguous matches.
  const matchesHead = pr => pr.state === 'open' && pr.head.sha === sha &&
    pr.head.repo?.id === source.id && pr.head.ref === branch;
  const pulls = await github.paginate(github.rest.pulls.list, {
    ...repo, state: 'open', head: `${source.owner.login}:${branch}`,
  });
  const matches = pulls.filter(pr => matchesHead(pr) &&
    (!linked?.length || linked.some(ref => ref.number === pr.number)));
  if (matches.length !== 1) return false;

  const issue_number = matches[0].number;
  const comments = await github.paginate(github.rest.issues.listComments, { ...repo, issue_number });
  const existing = comments.find(c => c.user?.login === 'github-actions[bot]' && c.body?.startsWith(marker));
  const { data: current } = await github.rest.pulls.get({ ...repo, pull_number: issue_number });
  if (!matchesHead(current)) return false;

  const body = mergeCPUReport(report, existing?.body, sha);
  if (existing) {
    await github.rest.issues.updateComment({ ...repo, comment_id: existing.id, body });
  } else {
    await github.rest.issues.createComment({ ...repo, issue_number, body });
  }
  return true;
}

module.exports = { mergeCPUReport, publishCPUReport };
