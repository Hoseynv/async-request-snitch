<?php

namespace Saraf;

use Psr\Http\Message\ServerRequestInterface;
use React\EventLoop\Loop;
use React\Http\Message\Response;
use React\Promise\Promise;
use React\Promise\PromiseInterface;
use React\Socket\ConnectionInterface;
use React\Socket\Connector;
use React\Socket\ConnectorInterface;
use React\Stream\CompositeStream;
use React\Stream\ThroughStream;

/**
 * Relays a WebSocket connection to the address given in `X-Proxy-To`.
 *
 * Only the HTTP handshake is interpreted. Once the target answers with 101, raw bytes are piped in both
 * directions, so frames, ping/pong, compression and subprotocols pass through untouched.
 */
class WebSocketTunnel
{
    const DEFAULT_TIMEOUT = 5;
    const MAX_RESPONSE_SIZE = 64 * 1024;
    const FLUSH_TIMEOUT = 10;

    // Hop-by-hop headers, these belong to a single connection and must be set by us
    const HOP_HEADERS = [
        'connection',
        'upgrade',
        'keep-alive',
        'transfer-encoding',
        'content-length',
        'te',
        'trailer',
        'proxy-connection',
    ];

    protected int $active = 0;

    /**
     * @param int $maxTunnels Each tunnel uses 2 sockets and PHP's default event loop can't handle more than 1024
     */
    public function __construct(
        protected ConnectorInterface $connector = new Connector([
            'timeout' => false, // the handshake timeout below covers connecting as well
            'tls' => ['alpn_protocols' => 'http/1.1'],
        ]),
        protected int                $maxTunnels = 400
    )
    {
    }

    public static function isUpgradeRequest(ServerRequestInterface $request): bool
    {
        return $request->getMethod() === 'GET'
            && strtolower($request->getHeaderLine('Upgrade')) === 'websocket';
    }

    public function open(ServerRequestInterface $request): PromiseInterface|Response
    {
        if (!$request->hasHeader('X-Proxy-To'))
            return $this->error(451, 'X-Proxy-To header is required');

        $target = $this->parseTarget($request->getHeader('X-Proxy-To')[0], $request->getUri()->getQuery());
        if ($target === null)
            return $this->error(451, 'X-Proxy-To is not a valid WebSocket address');

        $timeout = self::DEFAULT_TIMEOUT;
        if ($request->hasHeader('X-Proxy-Config')) {
            $config = json_decode($request->getHeader('X-Proxy-Config')[0], true);
            if (!is_array($config))
                return $this->error(451, 'X-Proxy-Config is not a valid JSON object');

            $timeout = $config['timeout'] ?? $timeout;
            if (!is_numeric($timeout) || $timeout <= 0)
                return $this->error(451, 'timeout must be a positive number');
        }

        if ($this->active >= $this->maxTunnels)
            return $this->error(503, 'Too many open WebSocket connections');

        return $this->connect($target['uri'], $this->buildHandshake($request, $target), (float)$timeout);
    }

    private function connect(string $uri, string $handshake, float $timeout): PromiseInterface
    {
        $this->active++;
        $connection = null;
        $settled = false;

        $connecting = $this->connector->connect($uri);

        // Gives up on the handshake, does nothing once it has been completed
        $abort = function () use (&$connection, &$settled, &$timer, $connecting): bool {
            if ($settled) return false;

            $settled = true;
            $this->active--;
            if ($timer !== null) Loop::cancelTimer($timer);
            $connecting->cancel();
            $connection?->close();
            return true;
        };

        return new Promise(function ($resolve) use (&$connection, &$settled, &$timer, $connecting, $abort, $handshake, $timeout, $uri) {
            $fail = function (string $reason) use ($abort, $resolve, $uri) {
                if (!$abort()) return;

                echo 'WebSocket Failed: ' . $uri . ' ' . $reason . PHP_EOL;
                $resolve($this->error(504, $reason));
            };

            $timer = Loop::addTimer($timeout, fn() => $fail('Handshake timed out after ' . $timeout . ' seconds'));

            $connecting->then(function (ConnectionInterface $conn) use (&$connection, &$settled, &$timer, $abort, $fail, $resolve, $handshake) {
                if ($settled) {
                    $conn->close();
                    return;
                }

                $connection = $conn;
                $buffer = '';

                $onClose = fn() => $fail('Target closed the connection during handshake');
                $onData = function (string $chunk) use (&$buffer, &$onData, &$settled, &$timer, $onClose, $conn, $abort, $fail, $resolve) {
                    $buffer .= $chunk;

                    $end = strpos($buffer, "\r\n\r\n");
                    if ($end === false) {
                        if (strlen($buffer) > self::MAX_RESPONSE_SIZE) $fail('Handshake response is too large');
                        return;
                    }

                    $head = $this->parseHead(substr($buffer, 0, $end));
                    if ($head === null) {
                        $fail('Target sent an invalid handshake response');
                        return;
                    }

                    [$code, $headers] = $head;
                    $rest = substr($buffer, $end + 4);

                    if ($code !== 101) {
                        $response = $this->refusal($code, $headers, $rest);
                        if ($response !== null && $abort()) $resolve($response);
                        return;
                    }

                    $settled = true;
                    Loop::cancelTimer($timer);
                    $conn->removeListener('data', $onData);
                    $conn->removeListener('close', $onClose);

                    $this->pipe($conn, $headers, $rest, $resolve);
                };

                $conn->on('data', $onData);
                $conn->on('close', $onClose);
                $conn->write($handshake);
            }, fn(\Throwable $e) => $fail($e->getMessage()));
        }, function ($_, $reject) use ($abort) {
            // the client left before the handshake was completed
            $abort();
            $reject(new \RuntimeException('Client closed the connection during handshake'));
        });
    }

    private function pipe(ConnectionInterface $conn, array $headers, string $rest, callable $resolve): void
    {
        $toClient = new ThroughStream();
        $toTarget = new ThroughStream();

        $conn->pipe($toClient);
        $toTarget->pipe($conn, ['end' => false]); // ended below

        // A reset connection closes without an "end" event, so both sides have to be ended explicitly
        $closed = false;
        $flushTimer = null;
        $conn->on('close', function () use ($toClient, $toTarget, &$closed, &$flushTimer) {
            $closed = true;
            $this->active--;
            if ($flushTimer !== null) Loop::cancelTimer($flushTimer);
            $toClient->end();
            $toTarget->close();
        });
        $toTarget->on('close', function () use ($conn, &$closed, &$flushTimer) {
            if ($closed) return;

            // flush what the client sent before leaving, but don't wait forever for a stuck target
            $flushTimer = Loop::addTimer(self::FLUSH_TIMEOUT, fn() => $conn->close());
            $conn->end();
        });

        $upgrade = $this->withoutHeaders($headers, self::HOP_HEADERS);
        $upgrade['Upgrade'] = 'websocket';

        // The server attaches the client synchronously while resolving,
        // so frames which arrived along with the handshake can be sent right after it
        $resolve(new Response(101, $upgrade, new CompositeStream($toClient, $toTarget)));
        if ($rest !== '') $toClient->write($rest);
    }

    /**
     * Passes the target's own answer to the client when it doesn't accept the handshake
     *
     * @return Response|null null when the body is not complete yet
     */
    private function refusal(int $code, array $headers, string $body): ?Response
    {
        $length = null;
        foreach ($headers as $name => $values)
            if (strtolower($name) === 'content-length') $length = (int)$values[0];

        $headers = $this->withoutHeaders($headers, self::HOP_HEADERS);

        if ($code >= 200 && $length !== null && $length <= self::MAX_RESPONSE_SIZE) {
            if (strlen($body) < $length) return null;
            return new Response($code, $headers, substr($body, 0, $length));
        }

        // Unknown length (e.g. chunked) or too large, not worth relaying
        $headers = $this->withoutHeaders($headers, ['content-type', 'content-encoding']);
        return $this->error(
            $code >= 200 ? $code : 504,
            'Target refused the WebSocket handshake with status ' . $code,
            $headers
        );
    }

    /**
     * @return array{uri: string, host: string, path: string}|null
     */
    private function parseTarget(string $url, string $extraQuery): ?array
    {
        // spaces and control characters would break the request line
        if (preg_match('/[\x00-\x20\x7f]/', $url)) return null;

        $parts = parse_url($url);
        if (!isset($parts['scheme'], $parts['host']) || isset($parts['user'])) return null;

        $secure = match (strtolower($parts['scheme'])) {
            'wss', 'https' => true,
            'ws', 'http' => false,
            default => null,
        };
        if ($secure === null) return null;

        $defaultPort = $secure ? 443 : 80;
        $port = $parts['port'] ?? $defaultPort;

        // the query of the proxy url is added to the target, same as normal GET requests
        $query = implode('&', array_filter([$parts['query'] ?? '', $extraQuery], fn($q) => $q !== ''));

        return [
            'uri' => ($secure ? 'tls://' : 'tcp://') . $parts['host'] . ':' . $port,
            'host' => $parts['host'] . ($port === $defaultPort ? '' : ':' . $port),
            'path' => ($parts['path'] ?? '/') . ($query === '' ? '' : '?' . $query),
        ];
    }

    private function buildHandshake(ServerRequestInterface $request, array $target): string
    {
        $headers = $this->withoutHeaders(
            $request->getHeaders(),
            [...self::HOP_HEADERS, ...array_map('strtolower', JsonSnitchServer::BAD_HEADERS)]
        );
        if ($request->hasHeader('X-Proxy-Debug')) var_dump($headers);

        $lines = [
            'GET ' . $target['path'] . ' HTTP/1.1',
            'Host: ' . $target['host'],
            'User-Agent: ReactPHP/1', // what normal requests are sent with
            'Connection: Upgrade',
            'Upgrade: websocket',
        ];
        foreach ($headers as $name => $values)
            foreach ($values as $value)
                $lines[] = $name . ': ' . $value;

        return implode("\r\n", $lines) . "\r\n\r\n";
    }

    /**
     * @return array{int, array<string, string[]>}|null
     */
    private function parseHead(string $head): ?array
    {
        $lines = explode("\r\n", $head);
        if (!preg_match('#^HTTP/1\.[01] (\d{3})(?: |$)#', array_shift($lines), $match)) return null;

        $headers = [];
        foreach ($lines as $line) {
            $pair = explode(':', $line, 2);
            if (count($pair) !== 2) return null;
            $headers[$pair[0]][] = trim($pair[1]);
        }

        return [(int)$match[1], $headers];
    }

    private function withoutHeaders(array $headers, array $names): array
    {
        return array_filter($headers, fn($name) => !in_array(strtolower($name), $names, true), ARRAY_FILTER_USE_KEY);
    }

    private function error(int $code, string $message, array $headers = []): Response
    {
        return new Response($code, ['Content-Type' => 'application/json'] + $headers, json_encode([
            'result' => false,
            'error' => $message
        ]));
    }
}
