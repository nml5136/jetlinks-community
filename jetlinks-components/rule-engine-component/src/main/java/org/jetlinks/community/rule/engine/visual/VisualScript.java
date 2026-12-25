package org.jetlinks.community.rule.engine.visual;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.openjdk.nashorn.api.tree.*;
import reactor.core.scheduler.Schedulers;

import java.io.*;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

/**
 * Visual JS never receives a live ExecutionContext, RuleData, database or JVM object.
 * Only parsing runs in this JVM. An independently bounded child belongs to one deployment or replay.
 */
final class VisualScript {
    private static final Pattern HANDLER = Pattern.compile("\\bhandler\\s*\\.\\s*(?:onMessage|blocking)\\s*\\(");
    private static final Set<String> HOST = Set.of("java", "javax", "org", "Packages", "Java", "JavaImporter",
        "JavaAdapter", "load", "loadWithNewGlobal", "readLine", "readFully", "quit", "exit", "eval", "Function",
        "$EXEC", "$ENV", "engine", "importClass", "importPackage", "Polyglot");
    private static final ObjectMapper JSON = new ObjectMapper(JsonFactory.builder()
        .streamReadConstraints(StreamReadConstraints.builder().maxNestingDepth(16).maxStringLength(16384).build()).build());
    private static final Semaphore WORKERS = new Semaphore(16);
    private static final int LIMIT = 65536;

    private VisualScript() {}

    static boolean handler(String source) {
        return HANDLER.matcher(source).find();
    }

    static void validate(String id, String source) {
        if (!handler(source)) throw new VisualFlowException(id, "func", "请用 handler.onMessage 注册消息处理函数");
        try {
            var tree = Parser.create("--language=es6", "-strict").parse("function.js", source, diagnostic -> {
                if (diagnostic.getKind() == Diagnostic.Kind.ERROR) {
                    throw new VisualFlowException(id, "func", "JavaScript 第 " + diagnostic.getLineNumber() + " 行语法错误");
                }
            });
            tree.accept(new SimpleTreeVisitorES6<Void, Void>() {
                @Override
                public Void visitIdentifier(IdentifierTree node, Void unused) {
                    if (HOST.contains(node.getName())) {
                        throw new VisualFlowException(id, "func", "不允许访问宿主运行环境或加载外部脚本");
                    }
                    return null;
                }
            }, null);
        } catch (VisualFlowException e) {
            throw e;
        } catch (RuntimeException | StackOverflowError e) {
            throw new VisualFlowException(id, "func", "JavaScript 语法错误或嵌套过深");
        }
    }

    record Output(int port, Map<String, Object> data) {}

    private record Metadata(String id, String context, Map<String, Object> headers) {}

    static Map<String, Object> message(org.jetlinks.rule.engine.api.RuleData rule, Map<String, Object> data) {
        var input = new LinkedHashMap<>(data);
        var headers = new LinkedHashMap<String, Object>();
        // Transport credentials, tenant information and scheduler headers must never reach a script.
        for (String key : List.of("topic", "timestamp", "messageId", "contentType", "correlationId")) {
            rule.getHeader(key).filter(VisualSamples::scalar).ifPresent(value -> headers.put(key, value));
        }
        input.put("_scriptInput", new Metadata(rule.getId(), rule.getContextId(), headers));
        return input;
    }

    @SuppressWarnings("unchecked")
    static List<String> targets(Map<String, Object> config, int port) {
        return ((List<List<String>>) config.get("ports")).get(port);
    }

    static final class Session implements AutoCloseable {
        private final Object lock = new Object();
        private volatile boolean closed;
        private volatile Process process;
        private DataInputStream in;
        private DataOutputStream out;
        private final Set<String> compiled = new HashSet<>();

        List<Output> apply(String flow, String node, Map<String, Object> config, Map<String, Object> input) {
            synchronized (lock) {
                if (closed) throw new VisualFlowException(node, "func", "脚本会话已停止");
                try {
                    if (process == null || !process.isAlive()) start(node);
                    Process child = process;
                    if (closed) {
                        child.destroyForcibly();
                        throw new IOException();
                    }
                    boolean first = !compiled.contains(node);
                    int outputs = ((Number) config.getOrDefault("outputs", 1)).intValue();
                    Metadata meta = input.get("_scriptInput") instanceof Metadata value ? value : new Metadata(null, null, Map.of());
                    var request = Map.of("node", node, "flow", flow, "outputs", outputs,
                        "source", first ? config.get("func") : "", "data", VisualTransforms.values(input),
                        "id", Objects.toString(meta.id, ""), "contextId", Objects.toString(meta.context, flow), "headers", meta.headers);
                    byte[] message = JSON.writeValueAsBytes(request);
                    if (message.length > LIMIT) throw new VisualFlowException(node, "func", "脚本输入超过 64 KiB");
                    var timeout = Schedulers.parallel().schedule(child::destroyForcibly, first ? 4500 : 750, TimeUnit.MILLISECONDS);
                    byte[] response;
                    try {
                        out.writeInt(message.length);
                        out.write(message);
                        out.flush();
                        int size = in.readInt();
                        if (size < 1 || size > LIMIT) throw new IOException();
                        response = new byte[size];
                        in.readFully(response);
                    } finally {
                        timeout.dispose();
                    }
                    var reply = JSON.readTree(response);
                    var result = reply.path("ports");
                    if (!result.isArray() || result.size() > outputs) {
                        throw new VisualFlowException(node, "func", "脚本处理失败，请检查注册函数、输出数量和返回值");
                    }
                    compiled.add(node);
                    var logger = org.slf4j.LoggerFactory.getLogger(VisualScript.class);
                    if (logger.isDebugEnabled()) {
                        reply.path("logs").forEach(line -> logger.debug("visual [{} / {}] {}", flow, node,
                            line.asText().replaceAll("\\p{Cntrl}", " ")));
                    }
                    var values = new ArrayList<Output>();
                    for (int i = 0; i < result.size(); i++) {
                        if (!result.get(i).isNull()) {
                            var raw = JSON.treeToValue(result.get(i), Object.class);
                            var data = VisualTransforms.result(input, raw);
                            data.remove("_scriptInput");
                            values.add(new Output(i, data));
                        }
                    }
                    return values;
                } catch (IOException e) {
                    stopProcess();
                    throw new VisualFlowException(node, "func", "脚本超时、资源受限或执行环境不可用");
                }
            }
        }

        private void start(String node) throws IOException {
            if (!WORKERS.tryAcquire()) throw new VisualFlowException(node, "func", "本站脚本任务已达并发上限");
            try {
                List<String> args = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                    "-Xmx48m", "-Xss512k", "-XX:MaxMetaspaceSize=64m", "-XX:MaxDirectMemorySize=8m",
                    "-XX:ActiveProcessorCount=1", "-XX:+UseSerialGC", "-XX:TieredStopAtLevel=1", "-Djava.awt.headless=true",
                    "-cp", System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"))));
                String main = VisualScriptWorker.class.getName();
                if (VisualScript.class.getClassLoader().getClass().getName().startsWith("org.springframework.boot.loader.")) {
                    args.add("-Dloader.main=" + main);
                    args.add("org.springframework.boot.loader.launch.PropertiesLauncher");
                } else {
                    args.add(main);
                }
                var builder = new ProcessBuilder(args).redirectError(ProcessBuilder.Redirect.DISCARD);
                builder.environment().keySet().retainAll(Set.of("SystemRoot", "SystemDrive", "TEMP", "TMP"));
                Process child = builder.start();
                process = child;
                child.onExit().thenRun(WORKERS::release);
                in = new DataInputStream(child.getInputStream());
                out = new DataOutputStream(child.getOutputStream());
                compiled.clear();
            } catch (IOException | RuntimeException e) {
                WORKERS.release();
                throw e;
            }
        }

        private void stopProcess() {
            Process child = process;
            if (child != null && child.isAlive()) child.destroyForcibly();
        }

        @Override
        public void close() {
            closed = true;
            stopProcess();
        }
    }
}
