import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';

const INFRA_PATHS = [
  /^scripts\//,
  /^\.github\/workflows\//,
  /^mise\.toml$/,
];

const GO_PATHS = [
  /^cmd\//,
  /^internal\//,
  /^migrations\//,
  /^go\.(mod|sum)$/,
  /^\.golangci\.yml$/,
  /^deploy\//,
  /^\.dockerignore$/,
  /^config\.example\.yaml$/,
];

const GO_DEPS_PATHS = [
  /^go\.(mod|sum)$/,
];

const MIGRATION_PATHS = [
  /^migrations\//,
  /^kb\/migrations\//,
];

const KB_PATHS = [
  /^kb\//,
  /^proto\//,
  /^deploy\/(?:kb\.Dockerfile(?:\.dockerignore)?|docker-compose\.yml|migrate\.(?:Dockerfile|sh))$/,
  /^\.dockerignore$/,
];

const PROTO_PATHS = [
  /^proto\//,
  /^internal\/gen\//,
  /^kb\/generated\//,
  /^kb\/(?:pyproject\.toml|uv\.lock)$/,
];

export function needsGoDeps(paths) {
  const matches = rules => paths.some(path => rules.some(rule => rule.test(path)));
  return matches(INFRA_PATHS) || matches(GO_DEPS_PATHS);
}

export function scope(paths) {
  const matches = rules => paths.some(path => rules.some(rule => rule.test(path)));
  const infrastructure = matches(INFRA_PATHS);
  return {
    go: infrastructure || matches(GO_PATHS),
    kb: infrastructure || matches(KB_PATHS),
    proto: infrastructure || matches(PROTO_PATHS),
    migrations: infrastructure || matches(MIGRATION_PATHS),
    secrets: true,
  };
}

export function accepts(required, results) {
  if (results.scope !== 'success') return false;
  const expand = job => (job === 'go' ? ['go_lint', 'go_test'] : [job]);
  return Object.entries(required).every(([job, needed]) =>
    expand(job).every(name =>
      needed ? results[name] === 'success' : ['success', 'skipped'].includes(results[name])));
}

export function changedPaths(base, head, cwd, { threeDot = false } = {}) {
  const args = threeDot
    ? ['diff', '--no-renames', '--name-only', '-z', `${base}...${head}`]
    : ['diff', '--no-renames', '--name-only', '-z', base, head];
  return execFileSync('git', args, { cwd, encoding: 'utf8' }).split('\0').filter(Boolean);
}

export function checkMigrations(base, head, cwd, { threeDot = false } = {}) {
  const git = args => execFileSync('git', args, { cwd, encoding: 'utf8' }).split('\0').filter(Boolean);
  const existing = new Set(git(['ls-tree', '-r', '--name-only', '-z', base]).filter(p => /^(migrations|kb\/migrations)\/.*\.sql$/.test(p)));
  const changed = changedPaths(base, head, cwd, { threeDot });
  const modified = changed.filter(p => existing.has(p));
  if (modified.length) throw new Error(`已有迁移只能追加新文件：${modified.join(', ')}`);
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const [command, base, head, ...flags] = process.argv.slice(2);
  const threeDot = flags.includes('--three-dot');
  if (command === 'scope') {
    const paths = changedPaths(base, head, undefined, { threeDot });
    const required = scope(paths);
    for (const [key, value] of Object.entries(required)) console.log(`${key}=${value}`);
    console.log(`go_deps=${needsGoDeps(paths)}`);
    console.log(`required=${JSON.stringify(required)}`);
  } else if (command === 'migrations') {
    checkMigrations(base, head, undefined, { threeDot });
  } else if (command === 'acceptance') {
    const required = JSON.parse(process.env.SCOPE);
    const needs = JSON.parse(process.env.NEEDS);
    const results = Object.fromEntries(Object.entries(needs).map(([job, data]) => [job, data.result]));
    if (!accepts(required, results)) { console.error('CI acceptance failed', results); process.exit(1); }
  } else throw new Error('unknown command');
}
