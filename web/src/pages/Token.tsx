export default function Token({ onConnect }: { onConnect: () => void }) {
  return (
    <form
      className="login"
      onSubmit={(e) => {
        e.preventDefault();
        const token = new FormData(e.currentTarget).get("token") as string;
        localStorage.setItem("capgate-token", token);
        onConnect();
      }}
    >
      <h2>输入访问令牌</h2>
      <label>
        令牌
        <input
          name="token"
          type="password"
          required
          autoComplete="current-password"
        />
      </label>
      <button>连接</button>
    </form>
  );
}
