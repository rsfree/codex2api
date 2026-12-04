package app

import "net/http"

// 服务本身只提供 /v1 前缀的 API，浏览器直接访问域名原先会拿到一个裸 404，
// 用户无从知道管理面板在哪。根路径给一个最小入口页：一个令牌输入框 +
// 端点清单。页面是纯静态的，不含任何动态信息，也不需要鉴权。
const landingPageHTML = `<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>codex2api</title>
<style>
:root{color-scheme:light dark}
*{box-sizing:border-box}
body{margin:0;min-height:100vh;display:flex;align-items:center;justify-content:center;padding:24px;
background:#f6f7f9;color:#1a1d21;font:15px/1.6 -apple-system,BlinkMacSystemFont,"Segoe UI",system-ui,sans-serif}
.card{width:100%;max-width:420px;padding:28px;background:#fff;border:1px solid #e3e6ea;border-radius:12px;
box-shadow:0 1px 2px rgba(16,24,40,.04),0 8px 24px rgba(16,24,40,.06)}
h1{margin:0 0 4px;font-size:19px;letter-spacing:-.01em}
p.sub{margin:0 0 20px;color:#5b6572;font-size:13px}
label{display:block;margin-bottom:6px;font-size:12px;color:#5b6572}
input{width:100%;padding:9px 11px;border:1px solid #d5dae1;border-radius:8px;font-size:14px;
font-family:ui-monospace,SFMono-Regular,Menlo,monospace}
input:focus{outline:2px solid #93b4f5;border-color:#2563eb}
button{width:100%;margin-top:10px;padding:9px;border:0;border-radius:8px;background:#1a1d21;color:#fff;
font-size:14px;cursor:pointer}
button:hover{background:#000}
code{font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:12px;background:#f1f3f5;
padding:1px 5px;border-radius:4px}
ul{margin:16px 0 0;padding:0;list-style:none;font-size:12px;color:#5b6572}
li+li{margin-top:4px}
</style>
</head>
<body>
<form class="card" method="get" action="/admin">
  <h1>codex2api</h1>
  <p class="sub">OpenAI 兼容网关 · Codex 账号池</p>
  <label for="token">管理令牌</label>
  <input id="token" name="token" type="password" placeholder="ADMIN_TOKEN" autocomplete="current-password" required>
  <button type="submit">进入管理面板</button>
  <ul>
    <li>API 端点 <code>/v1/chat/completions</code> <code>/v1/responses</code></li>
    <li>模型清单 <code>GET /v1/models</code>（需 API key）</li>
    <li>健康检查 <code>GET /healthz</code></li>
  </ul>
</form>
</body>
</html>
`

// 浏览器导航到 /admin 但令牌缺失或不匹配时的提示页。
// 只在 Accept 含 text/html 时返回：脚本与扫描器仍是裸 404，维持
// 「不主动暴露管理面」的默认语义，同时不让真人卡在一个没有解释的 404 上。
const adminDeniedHTML = `<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>codex2api · 需要管理令牌</title>
<style>
:root{color-scheme:light dark}
*{box-sizing:border-box}
body{margin:0;min-height:100vh;display:flex;align-items:center;justify-content:center;padding:24px;
background:#f6f7f9;color:#1a1d21;font:15px/1.6 -apple-system,BlinkMacSystemFont,"Segoe UI",system-ui,sans-serif}
.card{width:100%;max-width:420px;padding:28px;background:#fff;border:1px solid #e3e6ea;border-radius:12px;
box-shadow:0 1px 2px rgba(16,24,40,.04),0 8px 24px rgba(16,24,40,.06)}
h1{margin:0 0 4px;font-size:19px;letter-spacing:-.01em}
p.sub{margin:0 0 20px;color:#5b6572;font-size:13px}
.warn{margin:0 0 18px;padding:10px 12px;background:#fff8e6;border:1px solid #f2d79b;border-radius:8px;
color:#7a5a00;font-size:13px}
label{display:block;margin-bottom:6px;font-size:12px;color:#5b6572}
input{width:100%;padding:9px 11px;border:1px solid #d5dae1;border-radius:8px;font-size:14px;
font-family:ui-monospace,SFMono-Regular,Menlo,monospace}
input:focus{outline:2px solid #93b4f5;border-color:#2563eb}
button{width:100%;margin-top:10px;padding:9px;border:0;border-radius:8px;background:#1a1d21;color:#fff;
font-size:14px;cursor:pointer}
button:hover{background:#000}
</style>
</head>
<body>
<form class="card" method="get" action="/admin">
  <h1>需要管理令牌</h1>
  <p class="sub">codex2api 管理面板</p>
  <p class="warn">令牌缺失或与 ADMIN_TOKEN 不匹配。</p>
  <label for="token">管理令牌</label>
  <input id="token" name="token" type="password" placeholder="ADMIN_TOKEN" autocomplete="current-password" required autofocus>
  <button type="submit">进入管理面板</button>
</form>
</body>
</html>
`

func writeHTML(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(body))
}
