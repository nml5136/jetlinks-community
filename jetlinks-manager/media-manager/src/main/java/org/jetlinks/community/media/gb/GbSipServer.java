package org.jetlinks.community.media.gb;

import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelOption;
import io.netty.channel.FixedRecvByteBufAllocator;
import io.netty.channel.socket.DatagramPacket;
import io.netty.util.NetUtil;
import lombok.extern.slf4j.Slf4j;
import org.w3c.dom.Element;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;
import reactor.netty.Connection;
import reactor.netty.udp.UdpServer;
import reactor.util.concurrent.Queues;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Station-side GB/T 28181 SIP registrar and live viewer over UDP/IPv4.
 * A single socket owns registrations, catalog transactions and live dialogs.
 * The caller allocates and verifies RTP receivers separately.
 */
@Slf4j
public final class GbSipServer {

    /** Password keys are the allowed device IDs. Keepalive is the maximum silence in seconds. */
    public record Config(String bindIp, int port, String platformId, String domain, String advertisedIp,
                         Map<String, String> passwords, int keepaliveSeconds, int advertisedPort) {
        public Config(String bindIp, int port, String platformId, String domain, String advertisedIp,
                      Map<String, String> passwords, int keepaliveSeconds) {
            this(bindIp, port, platformId, domain, advertisedIp, passwords, keepaliveSeconds, 0);
        }

        public Config {
            passwords = Map.copyOf(passwords);
            if (!NetUtil.isValidIpV4Address(bindIp) || !NetUtil.isValidIpV4Address(advertisedIp)
                || advertisedPort < 0 || advertisedPort > 65535
                || port < 0 || port > 65535 || keepaliveSeconds <= 0 || !platformId.matches("\\d{20}")
                || !domain.matches("[a-zA-Z0-9.-]+")) {
                throw new IllegalArgumentException("国标网关地址、平台编号、域或保活期限无效");
            }
            passwords.forEach((id, password) -> {
                if (!id.matches("\\d{20}") || password.isBlank()) {
                    throw new IllegalArgumentException("国标设备编号或密码无效");
                }
            });
        }

        @Override
        public String toString() {
            return "GB28181[" + platformId + "@" + bindIp + ":" + port + "]";
        }
    }

    /** A catalog leaf. The station selects camera types and explicitly mapped channels. */
    public record Item(String id, String name, boolean online) {
    }

    /** Called for authenticated device transitions and complete catalog snapshots. */
    public interface Listener {
        Mono<Void> online(String externalId);
        Mono<Void> offline(String externalId);
        Mono<Void> catalog(String externalId, List<Item> items);
    }

    private static final DateTimeFormatter DATE = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS");
    private static final String OK = "200 OK";
    private final Config config;
    private final Listener listener;
    private final AtomicInteger sequence = new AtomicInteger(ThreadLocalRandom.current().nextInt(100000, 900000));
    private final Map<String, GbDigest> challenges = new ConcurrentHashMap<>();
    private final Map<String, Registration> devices = new ConcurrentHashMap<>();
    private final Map<Route, Dialog> dialogs = new ConcurrentHashMap<>();
    private volatile Connection socket;
    private volatile Disposable receiver;
    private volatile boolean stopping;
    private Sinks.Many<Mono<Void>> callbacks;
    private Disposable worker;

    public GbSipServer(Config config, Listener listener) {
        this.config = Objects.requireNonNull(config);
        this.listener = Objects.requireNonNull(listener);
    }

    /** Binds the SIP endpoint. The lifecycle owner must call stop on shutdown. */
    public Mono<Void> start() {
        return Mono.defer(() -> {
            if (socket != null) {
                return Mono.error(new IllegalStateException("国标网关已启动"));
            }
            return UdpServer.create()
                            .host(config.bindIp())
                            .port(config.port())
                            .option(ChannelOption.RCVBUF_ALLOCATOR, new FixedRecvByteBufAllocator(65535))
                            .bind()
                            .doOnNext(this::listen)
                            .then();
        });
    }

    private void listen(Connection connection) {
        stopping = false;
        // Keep callback order without waiting for provisioning/DB work on the SIP receive path.
        // Size the queue for startup bursts of online + catalog + offline notifications.
        int capacity = Math.max(Queues.SMALL_BUFFER_SIZE, config.passwords().size() * 3);
        callbacks = Sinks.many().unicast().onBackpressureBuffer(Queues.<Mono<Void>>get(capacity).get());
        worker = callbacks.asFlux()
            .publishOn(Schedulers.parallel(), 1)
            .concatMap(action -> action.onErrorResume(error -> {
                log.warn("国标设备通知处理失败 ({})", error.getClass().getSimpleName());
                return Mono.empty();
            }))
            .subscribe();
        socket = connection;
        // Netty recycles the packet after onNext. Copy before queueing or crossing threads.
        Flux<Incoming> packets = connection.inbound().receiveObject()
            .ofType(DatagramPacket.class)
            .map(packet -> new Incoming(packet.sender(), ByteBufUtil.getBytes(packet.content())));
        Flux<Incoming> clock = Flux.interval(Duration.ofSeconds(1))
            .onBackpressureDrop()
            .map(ignore -> new Incoming(null, null));
        receiver = Flux.merge(packets, clock)
            .takeUntilOther(connection.onDispose())
            .filter(event -> !stopping)
            .concatMap(event -> Mono.defer(() -> event.peer == null ? expire() : receive(event))
                .onErrorResume(error -> {
                    log.warn("国标网关消息处理失败 ({})", error.getClass().getSimpleName());
                    return Mono.empty();
                }))
            .subscribe(ignore -> {}, error -> log.error("国标网关监听中断 ({})", error.getClass().getSimpleName()));
    }

    private Mono<Void> notifyListener(Mono<Void> task) {
        return Mono.fromRunnable(() -> {
            if (callbacks.tryEmitNext(task).isFailure() && !stopping) {
                throw new IllegalStateException("国标设备通知队列已满");
            }
        });
    }

    /** End active dialogs, mark registered devices offline and release the socket. */
    public Mono<Void> stop() {
        return Mono.defer(() -> {
            Connection connection = socket;
            if (connection == null) {
                return Mono.empty();
            }
            stopping = true;
            worker.dispose();
            List<String> registered = List.copyOf(devices.keySet());
            return Mono.usingWhen(Mono.just(connection), ignored -> Flux.fromIterable(List.copyOf(dialogs.keySet()))
                .flatMap(route -> bye(route.id, route.channel).onErrorResume(error -> {
                    log.warn("国标网关停止时发送结束请求失败 ({})", error.getClass().getSimpleName());
                    return Mono.empty();
                }), 8).then(), this::release)
                .thenMany(Flux.fromIterable(registered))
                .flatMapDelayError(listener::offline, 8, 1)
                .then();
        });
    }

    private Mono<Void> release(Connection connection) {
        receiver.dispose();
        connection.dispose();
        challenges.clear();
        devices.clear();
        dialogs.clear();
        // A replacement gateway can immediately bind the same port after stop completes.
        return connection.onDispose().doOnSuccess(ignored -> socket = null);
    }

    int port() {
        return ((InetSocketAddress) socket.channel().localAddress()).getPort();
    }

    /** Dispatch a catalog request. Results arrive later through Listener.catalog. */
    public Mono<Void> query(String externalId) {
        return Mono.defer(() -> {
            Registration device = connected(externalId);
            GbCatalog catalog = new GbCatalog(Integer.toString(nextSequence()));
            synchronized (device) {
                if (device.catalog != null && !device.catalog.expired()) {
                    return Mono.empty();
                }
                device.catalog = catalog;
            }
            String xml = "<?xml version=\"1.0\" encoding=\"GB2312\"?>\r\n<Query>\r\n"
                + "<CmdType>Catalog</CmdType>\r\n<SN>" + catalog.sn() + "</SN>\r\n"
                + "<DeviceID>" + externalId + "</DeviceID>\r\n</Query>\r\n";
            return send(device.peer, request("MESSAGE", device.peer, externalId, token(), token(),
                address(externalId), nextSequence(), token(), "Content-Type: Application/MANSCDP+xml\r\n", xml))
                .doOnError(error -> device.catalog = null);
        });
    }

    /** Send a PS/RTP invitation. Completion means that the final SIP response was ACKed. */
    public Mono<Void> invite(String externalId, String channelId, String mediaIp, int port, String ssrc) {
        return Mono.defer(() -> {
            if (!channelId.matches("\\d{20}") || !NetUtil.isValidIpV4Address(mediaIp)
                || port < 1 || port > 65535 || !ssrc.matches("\\d{10}")) {
                return Mono.error(new IllegalArgumentException("无效的国标点播参数"));
            }
            Registration device = connected(externalId);
            Route route = new Route(externalId, channelId);
            Target target = new Target(mediaIp, port, ssrc);
            Dialog dialog = dialogs.computeIfAbsent(route, key -> new Dialog(key, device.peer, target));
            if (!dialog.target.equals(target) || !dialog.peer.equals(device.peer)) {
                return Mono.error(new IllegalStateException("请先释放已有国标点播会话"));
            }
            return dialog.result;
        });
    }

    /** Idempotent. Cancel a pending invitation or send BYE for the established dialog. */
    public Mono<Void> bye(String externalId, String channelId) {
        return Mono.defer(() -> {
            Dialog dialog = dialogs.remove(new Route(externalId, channelId));
            if (dialog == null) {
                return Mono.empty();
            }
            dialog.confirmed.tryEmitError(new IllegalStateException("国标点播已停止"));
            return dialog.terminate();
        });
    }

    private Mono<Void> receive(Incoming event) {
        GbSipPacket packet;
        try {
            packet = GbSipPacket.parse(event.data);
        } catch (IllegalArgumentException malformed) {
            return Mono.empty();
        }
        if (packet.status() > 0 || "BYE".equals(packet.method())) {
            return handleDialog(packet, event.peer);
        }
        String id = GbSipPacket.user(packet.header("from"));
        if (!config.passwords().containsKey(id)) {
            return reply(event.peer, packet, "403 Forbidden", "");
        }
        try {
            if ("REGISTER".equals(packet.method())) {
                return register(id, event.peer, packet);
            }
            Registration device = devices.get(id);
            if (device == null || !device.peer.equals(event.peer) || device.expired()) {
                return reply(event.peer, packet, "403 Forbidden", "");
            }
            if ("MESSAGE".equals(packet.method())) {
                return message(id, device, packet);
            }
            return reply(event.peer, packet, "405 Method Not Allowed", "");
        } catch (IllegalArgumentException malformed) {
            return reply(event.peer, packet, "400 Bad Request", "");
        }
    }

    private Mono<Void> register(String id, InetSocketAddress peer, GbSipPacket packet) {
        if (!id.equals(GbSipPacket.user(packet.header("to")))) {
            return reply(peer, packet, "403 Forbidden", "");
        }
        int seconds = Integer.parseInt(packet.header("expires"));
        if (seconds < 0) {
            return reply(peer, packet, "400 Bad Request", "");
        }
        String headers = "Date: " + DATE.format(LocalDateTime.now()) + "\r\nExpires: " + seconds + "\r\n";
        if (!packet.header("contact").isEmpty()) {
            headers += "Contact: " + packet.header("contact") + "\r\n";
        }
        Registration current = devices.get(id);
        // A UDP retransmit is acknowledged without extending the original lease.
        if (current != null && current.peer.equals(peer) && current.register.equals(packet.headers())) {
            return reply(peer, packet, OK, headers);
        }
        GbDigest digest = challenges.get(id);
        if (digest == null || !digest.accepts(packet, peer, config.domain(), id, config.passwords().get(id))) {
            GbDigest challenge = new GbDigest(peer);
            challenges.put(id, challenge);
            return reply(peer, packet, "401 Unauthorized", challenge.challenge(config.domain()));
        }
        challenges.remove(id, digest);
        Mono<Void> ok = reply(peer, packet, OK, headers);
        if (seconds == 0) {
            return ok.then(Mono.defer(() -> disconnect(id)));
        }
        boolean changed = current == null || !current.peer.equals(peer) || current.expired();
        Registration registration = changed ? new Registration(peer) : current;
        registration.register = packet.headers();
        registration.lease = System.nanoTime() + Duration.ofSeconds(seconds).toNanos();
        registration.heartbeat();
        devices.put(id, registration);
        if (!changed) {
            return ok;
        }
        clearDialogs(id);
        return ok.then(notifyListener(Mono.defer(() -> listener.online(id)))).then(query(id));
    }

    private Mono<Void> message(String id, Registration device, GbSipPacket packet) {
        Element root = GbCatalog.parse(packet.body());
        if (!id.equals(GbCatalog.text(root, "DeviceID"))) {
            return reply(device.peer, packet, "403 Forbidden", "");
        }
        String command = GbCatalog.text(root, "CmdType");
        Mono<Void> ok = reply(device.peer, packet, OK, "");
        if ("Notify".equals(root.getTagName()) && "Keepalive".equalsIgnoreCase(command)) {
            device.heartbeat();
            return ok;
        }
        if (!"Response".equals(root.getTagName()) || !"Catalog".equalsIgnoreCase(command)) {
            return reply(device.peer, packet, "400 Bad Request", "");
        }
        synchronized (device) {
            GbCatalog pending = device.catalog;
            if (pending == null || pending.expired() || !pending.sn().equals(GbCatalog.text(root, "SN"))) {
                return ok;
            }
            try {
                if (!pending.append(root)) {
                    return ok;
                }
            } catch (IllegalArgumentException invalid) {
                device.catalog = null;
                throw invalid;
            }
            device.catalog = null;
            return ok.then(notifyListener(Mono.defer(() -> listener.catalog(id, pending.channels()))));
        }
    }

    private Mono<Void> handleDialog(GbSipPacket packet, InetSocketAddress peer) {
        if ("INVITE".equals(packet.method()) || "BYE".equals(packet.method()) && packet.status() == 0) {
            for (Dialog dialog : dialogs.values()) {
                if (peer.equals(dialog.peer) && dialog.callId.equals(packet.header("call-id"))) {
                    return dialog.receive(packet);
                }
            }
        }
        return packet.status() == 0 ? reply(peer, packet, "481 Call Does Not Exist", "") : Mono.empty();
    }

    private Mono<Void> expire() {
        challenges.values().removeIf(GbDigest::expired);
        return Flux.fromIterable(List.copyOf(devices.keySet()))
                   .filter(id -> {
                       Registration registration = devices.get(id);
                       return registration != null && registration.expired();
                   })
                   .concatMap(this::disconnect)
                   .then();
    }

    private Mono<Void> disconnect(String id) {
        if (devices.remove(id) == null) {
            return Mono.empty();
        }
        clearDialogs(id);
        return notifyListener(Mono.defer(() -> listener.offline(id)));
    }

    private void clearDialogs(String id) {
        dialogs.forEach((route, dialog) -> {
            if (route.id.equals(id) && dialogs.remove(route, dialog)) {
                dialog.confirmed.tryEmitError(new IllegalStateException("国标设备已离线"));
            }
        });
    }

    private Registration connected(String id) {
        Registration registration = devices.get(id);
        if (stopping || registration == null || registration.expired()) {
            throw new IllegalStateException("国标设备未注册或已离线");
        }
        return registration;
    }

    private String address(String id) {
        return "<sip:" + id + "@" + config.domain() + ">";
    }

    private String request(String method, InetSocketAddress peer, String user, String callId,
                           String fromTag, String to, int cseq, String branch, String extra, String body) {
        String local = config.advertisedIp() + ":" + (config.advertisedPort() == 0 ? port() : config.advertisedPort());
        return method + " sip:" + user + "@" + peer.getAddress().getHostAddress() + ":" + peer.getPort()
            + " SIP/2.0\r\nVia: SIP/2.0/UDP " + local + ";rport;branch=z9hG4bK" + branch
            + "\r\nFrom: " + address(config.platformId()) + ";tag=" + fromTag + "\r\nTo: " + to
            + "\r\nCall-ID: " + callId + "\r\nCSeq: " + cseq + " " + method
            + "\r\nMax-Forwards: 70\r\nContact: <sip:" + config.platformId() + "@" + local + ">\r\n"
            + extra + "Content-Length: " + body.getBytes(StandardCharsets.UTF_8).length + "\r\n\r\n" + body;
    }

    private Mono<Void> reply(InetSocketAddress peer, GbSipPacket packet, String status, String extra) {
        return send(peer, packet.reply(peer, status, extra, token()));
    }

    private Mono<Void> send(InetSocketAddress peer, String message) {
        return Mono.create(sink -> {
            Connection connection = socket;
            if (connection == null || connection.isDisposed()) {
                sink.error(new IllegalStateException("国标网关未启动"));
                return;
            }
            DatagramPacket datagram = new DatagramPacket(Unpooled.copiedBuffer(message, StandardCharsets.UTF_8), peer);
            connection.channel().writeAndFlush(datagram).addListener(sent -> {
                if (sent.isSuccess()) {
                    sink.success();
                } else {
                    sink.error(sent.cause());
                }
            });
        });
    }

    private int nextSequence() {
        return sequence.updateAndGet(value -> value >= 999999 ? 1 : value + 1);
    }

    private static String token() {
        return UUID.randomUUID().toString().replace("-", "");
    }

    private record Incoming(InetSocketAddress peer, byte[] data) {
    }

    private record Route(String id, String channel) {
    }

    private record Target(String ip, int port, String ssrc) {
    }

    private final class Registration {
        final InetSocketAddress peer;
        Map<String, String> register;
        volatile long lease;
        volatile long deadline;
        volatile GbCatalog catalog;

        Registration(InetSocketAddress peer) {
            this.peer = peer;
        }

        void heartbeat() {
            deadline = System.nanoTime() + Duration.ofSeconds(config.keepaliveSeconds()).toNanos();
        }

        boolean expired() {
            long now = System.nanoTime();
            return now >= deadline || now >= lease;
        }
    }

    private final class Dialog {
        final Route route;
        final InetSocketAddress peer;
        final Target target;
        final String callId = token();
        final String tag = token();
        final String branch = token();
        final int cseq = nextSequence();
        final Sinks.One<Void> confirmed = Sinks.one();
        final Mono<Void> result;
        volatile String remote;
        volatile boolean provisional;

        Dialog(Route route, InetSocketAddress peer, Target target) {
            this.route = route;
            this.peer = peer;
            this.target = target;
            String sdp = "v=0\r\no=" + config.platformId() + " 0 0 IN IP4 " + target.ip
                + "\r\ns=Play\r\nc=IN IP4 " + target.ip + "\r\nt=0 0\r\nm=video " + target.port
                + " RTP/AVP 96\r\na=recvonly\r\na=rtpmap:96 PS/90000\r\ny=" + target.ssrc + "\r\n";
            String headers = "Subject: " + route.channel + ":" + target.ssrc + "," + config.platformId()
                + ":0\r\nContent-Type: application/sdp\r\n";
            String invite = request("INVITE", peer, route.channel, callId, tag, address(route.channel),
                                    cseq, branch, headers, sdp);
            // Retransmit the same transaction until a provisional/final response arrives.
            Mono<Void> attempts = Flux.just(0, 500, 1000, 2000, 4000)
                .concatMap(delay -> Mono.delay(Duration.ofMillis(delay)))
                .takeWhile(ignored -> !provisional)
                .concatMap(ignored -> send(peer, invite))
                .then(Mono.never());
            result = Mono.firstWithSignal(confirmed.asMono(), attempts)
                         .timeout(Duration.ofSeconds(10))
                         .onErrorResume(TimeoutException.class, timeout -> terminate().then(Mono.error(timeout)))
                         .doOnError(error -> dialogs.remove(route, this))
                         .cache();
        }

        Mono<Void> receive(GbSipPacket packet) {
            if ("BYE".equals(packet.method())) {
                if (remote == null || !tag.equals(GbSipPacket.tag(packet.header("to")))
                    || !GbSipPacket.tag(remote).equals(GbSipPacket.tag(packet.header("from")))) {
                    return reply(peer, packet, "481 Call Does Not Exist", "");
                }
                dialogs.remove(route, this);
                return reply(peer, packet, OK, "");
            }
            if (!packet.header("cseq").equals(cseq + " INVITE") || !tag.equals(GbSipPacket.tag(packet.header("from")))) {
                return Mono.empty();
            }
            provisional = true;
            if (packet.status() < 200) {
                return Mono.empty();
            }
            String to = packet.header("to");
            if (GbSipPacket.tag(to).isEmpty()) {
                return Mono.empty();
            }
            boolean accepted = packet.status() < 300;
            if (accepted) {
                remote = to;
            }
            String ack = request("ACK", peer, route.channel, callId, tag, to, cseq, accepted ? token() : branch, "", "");
            return send(peer, ack)
                .doOnSuccess(ignore -> {
                    if (accepted) {
                        confirmed.tryEmitEmpty();
                    } else {
                        confirmed.tryEmitError(new IllegalStateException("国标设备拒绝点播 " + packet.status()));
                    }
                })
                .doOnError(confirmed::tryEmitError);
        }

        Mono<Void> terminate() {
            String to = remote;
            return send(peer, to == null
                ? request("CANCEL", peer, route.channel, callId, tag, address(route.channel), cseq, branch, "", "")
                : request("BYE", peer, route.channel, callId, tag, to, cseq + 1, token(), "", ""));
        }
    }
}
