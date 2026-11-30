"use strict";

const rows = document.querySelector("#rows");
const empty = document.querySelector("#empty");
const connection = document.querySelector("#connection");
const search = document.querySelector("#search");
const includeClosed = document.querySelector("#include-closed");
const scoreOrder = document.querySelector("#score-order");
const queues = Array.from(document.querySelectorAll("[data-queue]"));
let selectedQueue = "active";
let reviews = [];
let snapshot = null;
let loaded = false;

function element(tag, text, className) {
  const el = document.createElement(tag);
  if (text) el.textContent = text;
  if (className) el.className = className;
  return el;
}

function link(href, text) {
  const el = element("a", text);
  el.href = href;
  return el;
}

function count(number, label) {
  return number ? `${number} ${label}${number === 1 ? "" : "s"}` : "";
}

function checksLabel(review) {
  if (review.number === null) return ["—", "muted"];
  if (!review.live) return ["Unavailable", "muted"];
  switch (review.ci) {
    case "SUCCESS": return ["Passing", "positive"];
    case "ERROR":
    case "FAILURE": return ["Failing", "attention"];
    case "EXPECTED":
    case "PENDING": return ["Pending", "waiting"];
    default: return ["No result", "muted"];
  }
}

function reviewRow(review) {
  const tr = element("tr");
  tr.dataset.id = review.id;

  const pr = element("td", "", "pr");
  const labelText = review.number === null ? review.title : `#${review.number} ${review.title}`;
  const heading = review.url ? link(review.url, labelText) : element("span", labelText);
  heading.className = "pr-title";
  pr.append(heading);
  const info = review.number === null ? ["Local", review.branch, review.head?.slice(0, 8)]
                                      : [review.author, review.head?.slice(0, 8)];
  if (review.draft) info.push("Draft");
  if (review.queue === "archived") info.push(review.state.toLowerCase());
  pr.append(element("div", info.filter(Boolean).join(" · "), "minor"));

  const stage = element("td");
  const stages = {started: "Started", collected: "Evidence collected", reviewing: "Reviewing", briefed: "Brief ready"};
  stage.append(element("span", review.stale ? "Review out of date" : stages[review.stage], review.stale ? "attention" : ""));
  if (review.finding_score != null) {
    stage.append(element("span", ` · Score ${review.finding_score}`, "review-score"));
    const findings = element("div", "", "finding-counts");
    for (const severity of ["blocker", "should-fix", "nit"]) {
      const label = count(review.findings[severity], severity);
      if (label) findings.append(element("span", label, `finding-count finding-count--${severity}`));
    }
    if (!findings.children.length) {
      findings.append(element("span", "No active findings", "finding-count finding-count--clear"));
    }
    stage.append(findings);
  }
  if (!review.stale && review.verdicts?.unverified) {
    stage.append(element("div", `${review.verdicts.unverified} unverified`, "minor"));
  }

  const checks = element("td");
  const [label, tone] = checksLabel(review);
  const check = review.url && review.live ? link(`${review.url}/checks`, label) : element("span", label);
  check.className = `checks ${tone}`;
  checks.append(check);

  const next = element("td", "", "next");
  const action = review.action_url ? link(review.action_url, review.action) : element("span", review.action);
  if (review.queue === "maintainer") action.className = "attention";
  next.append(action);
  const details = [
    review.local_error, review.answers_error,
    ...(review.action_url ? [] : review.unresolved), count(review.open_questions, "open question"),
    review.unapplied_answers ? `${count(review.unapplied_answers, "answer")} to rerun` : "", count(review.changes, "requested fix"),
    ...review.holds.map(until => `On hold until ${until}`),
  ].filter(Boolean);
  if (review.stale) details.unshift(`Brief head ${review.report_head?.slice(0, 8) || "unrecorded"}`);
  if (review.mergeable === "CONFLICTING") details.push("GitHub reports merge conflicts");
  if (details.length) {
    const more = element("details");
    const list = element("ul");
    for (const line of details) list.append(element("li", line));
    more.append(element("summary", "Review details"), list);
    next.append(more);
  }

  const brief = element("td", "", "brief-links");
  if (review.brief) {
    brief.append(link(review.brief, "Read brief"), link(`${review.brief}.md`, "Markdown"));
  } else {
    brief.append(element("span", "—", "minor"));
  }
  tr.append(pr, stage, checks, next, brief);
  return tr;
}

function displayReviews() {
  const expanded = new Set(Array.from(rows.querySelectorAll("details[open]"), el => el.closest("tr").dataset.id));
  const active = reviews.filter(review => review.queue !== "archived");
  for (const btn of queues) {
    const queue = btn.dataset.queue;
    const subset = queue === "active" ? active : active.filter(review => review.queue === queue);
    btn.querySelector("strong").textContent = loaded ? subset.length : "–";
    btn.setAttribute("aria-pressed", queue === selectedQueue);
  }
  const query = search.value.trim().toLowerCase();
  const shown = (includeClosed.checked ? reviews : active).filter(review => {
    if (selectedQueue !== "active" && review.queue !== selectedQueue) return false;
    const number = review.number === null ? "" : `#${review.number}`;
    return [number, review.title, review.author, review.branch, review.repository, review.action]
      .join(" ").toLowerCase().includes(query);
  });
  const rendered = shown.map(review => {
    const row = reviewRow(review);
    const detail = row.querySelector("details");
    if (detail && expanded.has(review.id)) detail.open = true;
    return row;
  });
  rows.replaceChildren(...rendered);
  empty.hidden = shown.length > 0;
  if (loaded) empty.textContent = reviews.length ? "No reviews match this view." : "Start a review worktree to see it here.";
}

async function refresh() {
  try {
    const response = await fetch("/api/reviews", {cache: "no-store"});
    if (!response.ok) throw new Error(response.status);
    const data = await response.json();
    const weights = data.finding_weights;
    scoreOrder.textContent = `Merge candidates first · Lowest score first within each group · Blocker ${weights.blocker} · Should-fix ${weights["should-fix"]} · Nit ${weights.nit}`;
    loaded = true;
    const state = JSON.stringify(data.reviews);
    if (state !== snapshot) {
      snapshot = state;
      reviews = data.reviews;
      displayReviews();
    }
    const time = data.checked_at ? new Date(data.checked_at).toLocaleTimeString([], {hour: "numeric", minute: "2-digit"}) : "";
    const labels = {
      live: `GitHub checked at ${time}`,
      unavailable: time ? `GitHub unavailable · last checked at ${time}` : "GitHub unavailable · showing local review state",
      offline: "Local review state · GitHub polling off",
      connecting: "Checking GitHub…",
    };
    connection.textContent = labels[data.github];
    connection.dataset.live = data.github === "live" ? "true" : "false";
  } catch {
    connection.textContent = "Dashboard connection lost · retrying";
    connection.dataset.live = "false";
  } finally {
    window.setTimeout(refresh, 3000);
  }
}

for (const btn of queues) {
  btn.addEventListener("click", () => {
    selectedQueue = btn.dataset.queue;
    displayReviews();
  });
}
search.addEventListener("input", displayReviews);
includeClosed.addEventListener("change", () => {
  if (includeClosed.checked) selectedQueue = "active";
  displayReviews();
});
refresh();
