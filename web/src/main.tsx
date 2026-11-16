import { createRoot } from 'react-dom/client';
import './style.css';

const pages = [
  { path: '/ui/requests', title: '请求记录' },
  { path: '/ui/capabilities', title: '能力' },
];
const pathname = window.location.pathname.replace(/\/$/, '');
const page = pages.find(item => item.path === pathname);
const home = pathname === '/ui';
const title = page?.title ?? (home ? '控制面板' : '页面未找到');

createRoot(document.getElementById('root')!).render(
  <div className="layout">
    <aside>
      <a className="brand" href="/ui/">Gateway</a>
      <nav aria-label="主导航">
        {pages.map(item => (
          <a key={item.path} href={item.path} aria-current={page === item ? 'page' : undefined}>
            {item.title}
          </a>
        ))}
      </nav>
    </aside>
    <main>
      <header><h1>{title}</h1></header>
      <section className="empty" aria-labelledby="empty-title">
        <div className="empty-mark" aria-hidden="true">⌑</div>
        <h2 id="empty-title">{page || home ? '页面准备中' : '此路径暂无页面'}</h2>
        {home && <a href="/ui/requests">查看请求记录 →</a>}
        {!page && !home && <a href="/ui/">返回控制面板</a>}
      </section>
    </main>
  </div>,
);
