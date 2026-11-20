import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync, mkdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { execFileSync } from 'node:child_process';
import { scope, accepts, checkMigrations } from './ci.mjs';

test('文档跳过 Go；相关作业失败、取消、意外跳过均拒绝', () => {
  const docs = scope(['README.md', 'docs/DESIGN.md']);
  assert.deepEqual(docs, { go: false, web: false, kb: false, proto: false, migrations: false, secrets: true });
  assert.equal(accepts(docs, { scope: 'success', go: 'skipped', web: 'skipped', kb: 'skipped', proto: 'skipped', migrations: 'skipped', secrets: 'success' }), true);
  const required = scope(['internal/server/server.go', 'migrations/00002_next.sql']);
  const success = { scope: 'success', go: 'success', web: 'skipped', kb: 'skipped', proto: 'skipped', migrations: 'success', secrets: 'success' };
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

test('前端路径与汇总判定', () => {
  const required = scope(['web/src/main.tsx']);
  assert.deepEqual(required, { go: false, web: true, kb: false, proto: false, migrations: false, secrets: true });
  const results = { scope: 'success', go: 'skipped', web: 'success', kb: 'skipped', proto: 'skipped', migrations: 'skipped', secrets: 'success' };
  assert.equal(accepts(required, results), true);
  for (const web of ['skipped', 'failure', 'cancelled', undefined]) {
    assert.equal(accepts(required, { ...results, web }), false);
  }
  assert.equal(scope(['internal/server/server.go']).web, false);
  for (const path of ['scripts/ci.mjs', '.github/workflows/ci.yml', 'mise.toml']) {
    assert.equal(scope([path]).web, true);
  }
});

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
    assert.deepEqual(scope([path]), { ...expected, web: false, secrets: true }, path);
  }
  for (const path of ['scripts/ci.mjs', '.github/workflows/ci.yml', 'mise.toml']) {
    assert.equal(scope([path]).kb, true);
    assert.equal(scope([path]).proto, true);
  }
  const required = scope(['proto/knowledge/v1/knowledge.proto']);
  const results = {
    scope: 'success', go: 'skipped', web: 'skipped', kb: 'success',
    proto: 'success', migrations: 'skipped', secrets: 'success',
  };
  assert.equal(accepts(required, results), true);
  for (const job of ['kb', 'proto']) {
    for (const result of ['skipped', 'failure', 'cancelled', undefined]) {
      assert.equal(accepts(required, { ...results, [job]: result }), false);
    }
  }
});
