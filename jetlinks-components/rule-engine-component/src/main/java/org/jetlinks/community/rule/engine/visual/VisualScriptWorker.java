package org.jetlinks.community.rule.engine.visual;

import org.openjdk.nashorn.api.scripting.JSObject;
import org.openjdk.nashorn.api.scripting.NashornScriptEngineFactory;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Objects;

/** Child entry point. Only length-prefixed UTF-8 JSON crosses the process boundary. */
public final class VisualScriptWorker {
    private VisualScriptWorker() {}

    public static void main(String[] args) throws Exception {
        var factory = new NashornScriptEngineFactory();
        var engine = factory.getScriptEngine(new String[]{"--language=es6", "--no-java", "--no-syntax-extensions", "-strict"},
            VisualScriptWorker.class.getClassLoader(), ignored -> false);
        JSObject invoke;
        try (var bootstrap = Objects.requireNonNull(VisualScriptWorker.class.getResourceAsStream("script-runtime.js"))) {
            invoke = (JSObject) engine.eval(new String(bootstrap.readAllBytes(), StandardCharsets.UTF_8));
        }
        var input = new DataInputStream(System.in);
        var output = new DataOutputStream(System.out);
        while (true) {
            int size;
            try {
                size = input.readInt();
            } catch (java.io.EOFException end) {
                return;
            }
            if (size < 1 || size > 65536) return;
            byte[] bytes = new byte[size];
            input.readFully(bytes);
            byte[] reply;
            try {
                String value = (String) invoke.call(null, new String(bytes, StandardCharsets.UTF_8));
                reply = value.getBytes(StandardCharsets.UTF_8);
                if (reply.length > 65536) reply = "null".getBytes(StandardCharsets.UTF_8);
            } catch (RuntimeException e) {
                reply = "null".getBytes(StandardCharsets.UTF_8);
            }
            output.writeInt(reply.length);
            output.write(reply);
            output.flush();
        }
    }
}
