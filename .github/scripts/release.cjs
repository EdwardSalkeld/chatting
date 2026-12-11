// Publish only after this repository's main-push checks pass. No deployment
// repositories, external write tokens, or unchecked workflow artifacts are used.
module.exports = async function release({ github, context, core }) {
  const run = context.payload.workflow_run;
  const { owner, repo } = context.repo;
  if (!run || run.conclusion !== 'success' || run.event !== 'push' ||
      run.head_branch !== 'main' ||
      run.head_repository?.full_name !== `${owner}/${repo}`) {
    core.info('Not a successful main-push CI run from this repository; skipping.');
    return;
  }
  if (!/^[0-9a-f]{40}$/.test(run.head_sha)) {
    throw new Error('Invalid CI source SHA');
  }
  const api = { owner, repo };
  const { data: branch } = await github.rest.repos.getBranch({ ...api, branch: 'main' });
  if (branch.commit.sha !== run.head_sha) {
    core.info('Main has advanced; leaving publication to its successful CI run.');
    return;
  }
  const required = ['ci.yml', 'lint.yml', 'e2e.yml'];
  let ciRun;
  for (const workflow_id of required) {
    const { data } = await github.rest.actions.listWorkflowRuns({
      ...api, workflow_id, head_sha: run.head_sha, event: 'push', branch: 'main', per_page: 100,
    });
    const candidates = data.workflow_runs.filter(candidate =>
      candidate.head_sha === run.head_sha && candidate.event === 'push' &&
      candidate.head_branch === 'main' && candidate.head_repository?.full_name === `${owner}/${repo}`);
    candidates.sort((a, b) => b.id - a.id);
    const latest = candidates[0];
    if (!latest || latest.status !== 'completed' || latest.conclusion !== 'success') {
      core.info(`${workflow_id} has not passed for ${run.head_sha}; waiting for all checks.`);
      return;
    }
    if (workflow_id === 'ci.yml') ciRun = latest;
  }
  if (!Number.isSafeInteger(ciRun.run_number) || ciRun.run_number <= 0) {
    throw new Error('Invalid CI run number');
  }
  const tag = `v0.1.${ciRun.run_number}`;
  const ref = `tags/${tag}`;
  let existing;
  try {
    existing = (await github.rest.git.getRef({ ...api, ref })).data;
  } catch (error) {
    if (error.status !== 404) throw error;
  }
  if (existing) {
    if (existing.object.type !== 'commit' || existing.object.sha !== run.head_sha) {
      throw new Error(`Refusing to overwrite ${tag}: it does not identify the tested commit`);
    }
  } else {
    await github.rest.git.createRef({ ...api, ref: `refs/${ref}`, sha: run.head_sha });
  }
  try {
    await github.rest.repos.getReleaseByTag({ ...api, tag });
    core.info(`${tag} already has a release; leaving it unchanged.`);
    return;
  } catch (error) {
    if (error.status !== 404) throw error;
  }
  await github.rest.repos.createRelease({
    ...api, tag_name: tag, target_commitish: run.head_sha,
    name: `Chatting ${tag}`, generate_release_notes: true, make_latest: 'legacy',
    body: `Source and Nix packages verified by CI run ${ciRun.html_url}; Lint and E2E also passed.`,
  });
  core.info(`Published ${tag} from ${run.head_sha}.`);
};
