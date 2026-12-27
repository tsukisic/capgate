import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync, mkdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { execFileSync } from 'node:child_process';
import { scope, needsGoDeps, accepts, changedPaths, checkMigrations } from './ci.mjs';

test('文档跳过 Go；相关作业失败、取消、意外跳过均拒绝', () => {
  const docs = scope(['README.md', 'docs/DESIGN.md']);
  assert.deepEqual(docs, { go: false, kb: false, proto: false, migrations: false, secrets: true });
  assert.equal(accepts(docs, { scope: 'success', go_lint: 'skipped', go_test: 'skipped', kb: 'skipped', proto: 'skipped', migrations: 'skipped', secrets: 'success' }), true);
  const required = scope(['internal/server/server.go', 'migrations/00002_next.sql']);
  const success = { scope: 'success', go_lint: 'success', go_test: 'success', kb: 'skipped', proto: 'skipped', migrations: 'success', secrets: 'success' };
  assert.equal(accepts(required, success), true);
  for (const job of Object.keys(success).filter(job => success[job] === 'success')) {
    for (const result of ['failure', 'cancelled', 'skipped', undefined]) {
      assert.equal(accepts(required, { ...success, [job]: result }), false, `${job}: ${result}`);
    }
  }
  assert.equal(scope(['.github/workflows/ci.yml']).go, true);
  assert.equal(scope(['.dockerignore']).go, true);
});

for (const dir of ['migrations', 'kb/migrations']) {
  test(`${dir}：已有迁移修改、删除、改名失败，追加通过`, () => {
    const cwd = mkdtempSync(join(tmpdir(), 'gateway-ci-'));
    const git = (...args) => execFileSync('git', args, { cwd, encoding: 'utf8' }).trim();
    const initial = `${dir}/00001_init.sql`;
    const extra = `${dir}/00002_next.sql`;
    const renamed = `${dir}/00003_rename.sql`;

    try {
      git('init');
      git('config', 'user.email', 'test@example.invalid');
      git('config', 'user.name', 'test');
      mkdirSync(join(cwd, dir), { recursive: true });
      writeFileSync(join(cwd, initial), '-- +goose Up\nSELECT 1;\n');
      git('add', initial);
      git('commit', '-m', 'base');
      const base = git('rev-parse', 'HEAD');

      writeFileSync(join(cwd, extra), '-- +goose Up\nSELECT 2;\n');
      git('add', extra);
      git('commit', '-m', 'append');
      assert.doesNotThrow(() => checkMigrations(base, 'HEAD', cwd));

      writeFileSync(join(cwd, initial), 'SELECT 3;\n');
      git('add', initial);
      git('commit', '-m', 'modify');
      assert.throws(() => checkMigrations('HEAD^', 'HEAD', cwd), /已有迁移/);

      git('mv', initial, renamed);
      git('commit', '-m', 'rename');
      assert.throws(() => checkMigrations('HEAD^', 'HEAD', cwd), /已有迁移/);

      git('rm', renamed);
      git('commit', '-m', 'delete');
      assert.throws(() => checkMigrations('HEAD^', 'HEAD', cwd), /已有迁移/);
    } finally {
      rmSync(cwd, { recursive: true, force: true });
    }
  });
}

test('知识库与契约按路径触发，汇总要求相关作业成功', () => {
  for (const [path, expected] of [
    ['kb/kb_service/server.py', { kb: true, proto: false, migrations: false, go: false }],
    ['kb/migrations/00001_init.sql', { kb: true, proto: false, migrations: true, go: false }],
    ['proto/knowledge/v1/knowledge.proto', { kb: true, proto: true, migrations: false, go: false }],
    ['kb/generated/knowledge/v1/knowledge_pb2.py', { kb: true, proto: true, migrations: false, go: false }],
    ['internal/gen/knowledge/v1/knowledge.pb.go', { kb: false, proto: true, migrations: false, go: true }],
    ['kb/uv.lock', { kb: true, proto: true, migrations: false, go: false }],
    ['deploy/docker-compose.yml', { kb: true, proto: false, migrations: false, go: true }],
  ]) {
    assert.deepEqual(scope([path]), { ...expected, secrets: true }, path);
  }
  for (const path of ['scripts/ci.mjs', '.github/workflows/ci.yml', 'mise.toml']) {
    assert.equal(scope([path]).kb, true);
    assert.equal(scope([path]).proto, true);
  }
  const required = scope(['proto/knowledge/v1/knowledge.proto']);
  const results = {
    scope: 'success', go_lint: 'skipped', go_test: 'skipped', kb: 'success',
    proto: 'success', migrations: 'skipped', secrets: 'success',
  };
  assert.equal(accepts(required, results), true);
  for (const job of ['kb', 'proto']) {
    for (const result of ['skipped', 'failure', 'cancelled', undefined]) {
      assert.equal(accepts(required, { ...results, [job]: result }), false);
    }
  }
});

test('Go 依赖与漏洞门禁仅在 go.mod/go.sum 或基础设施改动时触发', () => {
  assert.equal(needsGoDeps(['internal/server/server.go']), false);
  assert.equal(needsGoDeps(['README.md']), false);
  assert.equal(needsGoDeps(['go.mod']), true);
  assert.equal(needsGoDeps(['go.sum']), true);
  assert.equal(needsGoDeps(['mise.toml']), true);
  assert.equal(needsGoDeps(['.github/workflows/ci.yml']), true);
});

test('PR 分支落后 main 时，三点 diff 不把 main 新增迁移/KB 误算进当前 PR', () => {
  const cwd = mkdtempSync(join(tmpdir(), 'gateway-ci-diverge-'));
  const git = (...args) => execFileSync('git', args, { cwd, encoding: 'utf8' }).trim();

  try {
    git('init');
    git('config', 'user.email', 'test@example.invalid');
    git('config', 'user.name', 'test');
    mkdirSync(join(cwd, 'migrations'), { recursive: true });
    mkdirSync(join(cwd, 'kb'), { recursive: true });
    mkdirSync(join(cwd, 'internal/server'), { recursive: true });
    writeFileSync(join(cwd, 'migrations/00001_init.sql'), '-- +goose Up\nSELECT 1;\n');
    git('add', '.');
    git('commit', '-m', 'base');

    // Create a PR branch that only edits Go code.
    git('checkout', '-b', 'pr-branch');
    writeFileSync(join(cwd, 'internal/server/mcp.go'), 'package server\n');
    git('add', 'internal/server/mcp.go');
    git('commit', '-m', 'pr: go change');
    const prHead = git('rev-parse', 'HEAD');

    // Advance base branch with a new migration and KB file.
    git('checkout', '-');
    writeFileSync(join(cwd, 'migrations/00002_main_only.sql'), '-- +goose Up\nSELECT 2;\n');
    writeFileSync(join(cwd, 'kb/app.py'), 'x = 1\n');
    git('add', '.');
    git('commit', '-m', 'main: add migration and kb');
    const mainHead = git('rev-parse', 'HEAD');

    // Three-dot diff sees only the PR's own changes and passes migration check.
    assert.deepEqual(changedPaths(mainHead, prHead, cwd, { threeDot: true }), ['internal/server/mcp.go']);
    assert.deepEqual(scope(changedPaths(mainHead, prHead, cwd, { threeDot: true })), {
      go: true, kb: false, proto: false, migrations: false, secrets: true,
    });
    assert.doesNotThrow(() => checkMigrations(mainHead, prHead, cwd, { threeDot: true }));

    // Modifying an existing migration or colliding with main's new migration filename still fails.
    git('checkout', 'pr-branch');
    writeFileSync(join(cwd, 'migrations/00002_main_only.sql'), '-- +goose Up\nSELECT 99;\n');
    git('add', 'migrations/00002_main_only.sql');
    git('commit', '-m', 'pr: colliding migration');
    assert.throws(() => checkMigrations(mainHead, 'HEAD', cwd, { threeDot: true }), /已有迁移/);
  } finally {
    rmSync(cwd, { recursive: true, force: true });
  }
});
