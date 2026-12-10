package io.kestra.plugin.aws;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;

/**
 * Minimal HTTP proxy bound to loopback that also plays the origin server: it answers 407 until the expected
 * Basic credentials arrive, then serves the canned response for each request. It handles CONNECT tunnels (Netty, CRT)
 * and absolute-form requests (Apache over http://).
 */
public final class LoopbackProxy implements AutoCloseable {
    public record Seen(String method, String target, String proxyAuthorization, int status) {
    }

    public record Request(String method, String target, String body) {
    }

    private final ServerSocket serverSocket;
    private final String expectedAuthorization;
    private final Function<Request, String> origin;
    private final List<Seen> seen = new CopyOnWriteArrayList<>();

    public LoopbackProxy(String username, String password, Function<Request, String> origin) throws IOException {
        this.serverSocket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        this.expectedAuthorization = "Basic " + Base64.getEncoder().encodeToString((username + ":" + password).getBytes(StandardCharsets.UTF_8));
        this.origin = origin;
        var acceptor = new Thread(this::acceptLoop, "loopback-proxy-acceptor");
        acceptor.setDaemon(true);
        acceptor.start();
    }

    public int port() {
        return serverSocket.getLocalPort();
    }

    public List<Seen> seen() {
        return seen;
    }

    public long count(int status) {
        return seen.stream().filter(s -> s.status() == status).count();
    }

    public long authorized() {
        return seen.stream().filter(s -> s.status() == 200 && expectedAuthorization.equals(s.proxyAuthorization())).count();
    }

    @Override
    public void close() throws IOException {
        serverSocket.close();
    }

    private void acceptLoop() {
        while (!serverSocket.isClosed()) {
            try {
                var socket = serverSocket.accept();
                var worker = new Thread(() -> serve(socket), "loopback-proxy-worker");
                worker.setDaemon(true);
                worker.start();
            } catch (IOException e) {
                return;
            }
        }
    }

    private void serve(Socket socket) {
        try (socket) {
            var in = socket.getInputStream();
            var out = socket.getOutputStream();
            var tunnelled = false;

            while (true) {
                var requestLine = readLine(in);
                if (requestLine == null || requestLine.isEmpty()) {
                    return;
                }
                var parts = requestLine.split(" ");
                var headers = new HashMap<String, String>();
                String line;
                while ((line = readLine(in)) != null && !line.isEmpty()) {
                    var idx = line.indexOf(':');
                    headers.put(line.substring(0, idx).trim().toLowerCase(), line.substring(idx + 1).trim());
                }
                var body = readBody(in, headers);
                var method = parts[0];
                var target = parts[1];
                var auth = headers.get("proxy-authorization");

                if (!tunnelled && !expectedAuthorization.equals(auth)) {
                    seen.add(new Seen(method, target, auth, 407));
                    write(out, "HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic realm=\"test\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                    return;
                }

                if ("CONNECT".equals(method)) {
                    seen.add(new Seen(method, target, auth, 200));
                    write(out, "HTTP/1.1 200 Connection Established\r\n\r\n");
                    tunnelled = true;
                    continue;
                }

                if (!tunnelled) {
                    seen.add(new Seen(method, target, auth, 200));
                }
                var payload = origin.apply(new Request(method, target, body)).getBytes(StandardCharsets.UTF_8);
                write(out, "HTTP/1.1 200 OK\r\nContent-Type: text/xml\r\nContent-Length: " + payload.length + "\r\n\r\n");
                out.write(payload);
                out.flush();
            }
        } catch (IOException ignored) {
            // The client closing the connection ends the worker.
        }
    }

    private static void write(OutputStream out, String value) throws IOException {
        out.write(value.getBytes(StandardCharsets.UTF_8));
        out.flush();
    }

    private static String readBody(InputStream in, Map<String, String> headers) throws IOException {
        var length = headers.containsKey("content-length") ? Integer.parseInt(headers.get("content-length")) : 0;
        return new String(in.readNBytes(length), StandardCharsets.UTF_8);
    }

    private static String readLine(InputStream in) throws IOException {
        var buffer = new ByteArrayOutputStream();
        int b;
        while ((b = in.read()) != -1) {
            if (b == '\n') {
                var bytes = buffer.toByteArray();
                var length = bytes.length > 0 && bytes[bytes.length - 1] == '\r' ? bytes.length - 1 : bytes.length;
                return new String(bytes, 0, length, StandardCharsets.UTF_8);
            }
            buffer.write(b);
        }
        return buffer.size() == 0 ? null : buffer.toString(StandardCharsets.UTF_8);
    }
}
