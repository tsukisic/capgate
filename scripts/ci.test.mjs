import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync, mkdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { execFileSync } from 'node:child_process';
import { scope, accepts, checkMigrations } from './ci.mjs';

test('文档跳过 Go；相关作业失败、取消、意外跳过均拒绝', () => {
  const docs = scope(['README.md', 'docs/DESIGN.md']);
  assert.deepEqual(docs, { go: false, web: false, migrations: false, secrets: true });
  assert.equal(accepts(docs, { scope: 'success', go: 'skipped', web: 'skipped', migrations: 'skipped', secrets: 'success' }), true);
  const required = scope(['internal/server/server.go', 'migrations/00002_next.sql']);
  const success = { scope: 'success', go: 'success', web: 'skipped', migrations: 'success', secrets: 'success' };
  assert.equal(accepts(required, success), true);
  for (const job of Object.keys(success).filter(job => job !== 'web')) {
    for (const result of ['failure', 'cancelled', 'skipped', undefined]) {
      assert.equal(accepts(required, { ...success, [job]: result }), false, `${job}: ${result}`);
    }
  }
  assert.equal(scope(['.github/workflows/ci.yml']).go, true);
  assert.equal(scope(['.dockerignore']).go, true);
});

test('真实 Git 提交：已有迁移修改、删除、改名失败；追加通过', () => {
  const cwd = mkdtempSync(join(tmpdir(), 'gateway-ci-'));
  const git = (...args) => execFileSync('git', args, { cwd, encoding: 'utf8' }).trim();
  try {
    git('init'); git('config', 'user.email', 'test@example.invalid'); git('config', 'user.name', 'test');
    mkdirSync(join(cwd, 'migrations'));
    writeFileSync(join(cwd, 'migrations/00001_init.sql'), '-- +goose Up\nSELECT 1;\n');
    git('add', 'migrations/00001_init.sql'); git('commit', '-m', 'base');
    const base = git('rev-parse', 'HEAD');
    writeFileSync(join(cwd, 'migrations/00002_next.sql'), '-- +goose Up\nSELECT 2;\n');
    git('add', 'migrations/00002_next.sql'); git('commit', '-m', 'append');
    assert.doesNotThrow(() => checkMigrations(base, 'HEAD', cwd));
    writeFileSync(join(cwd, 'migrations/00001_init.sql'), 'SELECT 3;\n');
    git('add', 'migrations/00001_init.sql'); git('commit', '-m', 'modify');
    assert.throws(() => checkMigrations(base, 'HEAD', cwd), /已有迁移/);
    git('mv', 'migrations/00001_init.sql', 'migrations/00003_rename.sql'); git('commit', '-m', 'rename');
    assert.throws(() => checkMigrations(base, 'HEAD', cwd), /已有迁移/);
    git('rm', 'migrations/00003_rename.sql'); git('commit', '-m', 'delete');
    assert.throws(() => checkMigrations(base, 'HEAD', cwd), /已有迁移/);
  } finally { rmSync(cwd, { recursive: true, force: true }); }
});

test('前端路径与汇总判定', () => {
  const required = scope(['web/src/main.tsx']);
  assert.deepEqual(required, { go: false, web: true, migrations: false, secrets: true });
  const results = { scope: 'success', go: 'skipped', web: 'success', migrations: 'skipped', secrets: 'success' };
  assert.equal(accepts(required, results), true);
  for (const web of ['skipped', 'failure', 'cancelled', undefined]) {
    assert.equal(accepts(required, { ...results, web }), false);
  }
  assert.equal(scope(['internal/server/server.go']).web, false);
  for (const path of ['scripts/ci.mjs', '.github/workflows/ci.yml', 'mise.toml']) {
    assert.equal(scope([path]).web, true);
  }
});
