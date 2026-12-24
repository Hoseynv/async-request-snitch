# Json Snitch Proxy

It's a really simple api based proxy to bypass sanctions or anything else like that!

## How to deploy?

### Docker

This project is shipped with `Dockerfile`! Just build it with below command:

```shell
> docker build -t snitch-proxy .
```

### CLI

First you should install `php` with `composer`. you need at least **`php 8`** and above. Then run below commands to
start project:

```shell
> composer install
> php server.php
```

## How to use?

It works in any language you think of. Just replace the url and put it in `X-Proxy-To` header.
for example in curl:

```shell
curl --location 'http://127.0.0.1:9898' \
--header 'X-Proxy-To: https://jsonplaceholder.typicode.com/todos/200' \
--header 'X-Proxy-Config: {"timeout": 1}'
```

additional configurations should go into `X-Proxy-Config`. config values are:

```json
{
  "timeout": 10,
  "followRedirects": true
}
```

1. `timeout`: the maximum time to wait for response from destination address
2. `followRedirects`: enable or disable follow redirects

### WebSocket

WebSocket connections work the same way, on the same port. Put the `ws://` or `wss://` address in the `X-Proxy-To`
header. For example with the `ws` package in Node.js:

```js
new WebSocket("ws://127.0.0.1:9898", {
  headers: {
    "X-Proxy-To": "wss://ws.postman-echo.com/raw",
    "X-Proxy-Config": '{"timeout": 10}'
  }
})
```

- `timeout` (default 5 seconds) only covers connecting and the handshake, an open connection has no time limit.
- `followRedirects` has no effect on WebSocket connections.
- The certificate of `wss://` addresses is verified.
- At most 400 WebSocket connections can be open at the same time, further ones get a `503` response.
- Browsers can't send custom headers with WebSocket, so this doesn't work from a web page.
- A reverse proxy in front of this server must forward `Upgrade` requests and allow long-lived connections.
