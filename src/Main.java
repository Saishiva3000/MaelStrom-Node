import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

@SuppressWarnings("unchecked")
public class Main {

    static final ObjectMapper mapper = new ObjectMapper();
    static final ExecutorService pool = Executors.newCachedThreadPool();
    static final ScheduledExecutorService reaper = Executors.newSingleThreadScheduledExecutor();

    static final ConcurrentHashMap<String, CountDownLatch> gates = new ConcurrentHashMap<>();
    static final ConcurrentHashMap<Integer, CompletableFuture<Map<String, Object>>> waiters = new ConcurrentHashMap<>();
    static final ConcurrentHashMap<Integer,Pending > callbacks = new ConcurrentHashMap<>();

    record Pending(Consumer<Map<String, Object>> callback,long timestamp){};

    static class Node {
        private String nodeId;
        private List<String> nodeIds;
        private final AtomicInteger nextMessageId = new AtomicInteger(0);

        void initialize(String nodeId, List<String> nodeIds) {
            this.nodeId = nodeId;
            this.nodeIds = nodeIds;
        }

        int newId() {
            return nextMessageId.getAndIncrement();
        }

        void send(int msgId, String dest, Map<String, Object> body) {
            Map<String, Object> copy = new HashMap<>(body);
            copy.put("msg_id", msgId);
            Map<String, Object> msg = new HashMap<>();
            msg.put("src", nodeId);
            msg.put("dest", dest);
            msg.put("body", copy);
            try {
                String out = mapper.writeValueAsString(msg);
                synchronized (this) {
                    System.out.println(out);
                    System.out.flush();
                }
            } catch (JsonProcessingException e) {
                throw new RuntimeException(e);
            }
        }

        void reply(int inReplyTo, String dest, Map<String, Object> body) {
            Map<String, Object> copy = new HashMap<>(body);
            copy.put("in_reply_to", inReplyTo);
            send(newId(), dest, copy);
        }

        void error(int inReplyTo, String dest, int code, String text) {
            reply(inReplyTo, dest, Map.of("type", "error", "code", code, "text", text));
        }
    }

    static long backOffMs(int attempt,double base){
        Random random = new Random();
        double delay = base * Math.powExact(2,attempt);
        int x = random.nextInt(0,100);
        double jitter = base * x/100;
        return (long) Math.min(delay+jitter,2000);
    }


    public static void main(String[] args) throws IOException {
        reaper.scheduleAtFixedRate(() -> reap(),500,500,TimeUnit.MILLISECONDS);
        Node node = new Node();
        BufferedReader reader = new BufferedReader(new InputStreamReader(System.in));
        String line;
        while ((line = reader.readLine()) != null) {
            if (line.isBlank()) continue;
            try {
                handleMessage(mapper.readValue(line, Map.class), node);
            } catch (JsonProcessingException e) {
                System.err.println("Skipping malformed line: " + line);
            } catch (RuntimeException e) {
                System.err.println("Failed to handle: " + line + " because of " + e);
            }
        }
        pool.shutdown();
        reaper.shutdownNow();
    }

    private static int reap() {
        int reaped = 0;
        for (int key : callbacks.keySet()){
            Pending pending = callbacks.get(key);
            if(pending == null) continue;
            if(Duration.ofNanos(System.nanoTime()).toSeconds()-  Duration.ofNanos(pending.timestamp()).toSeconds() < 2){
                continue;
            }
            pending = callbacks.remove(key);
            if(pending != null){
                reaped++;
                 try {
                     pending.callback().accept(null);
                 }
                 catch (RuntimeException e){
                     System.err.println("Callback failed: " + e);
                 }
            }
        }
        return reaped;
    }

    static void handleMessage(Map<String, Object> json, Node node) {
        if (!(json.get("src") instanceof String src) || !(json.get("body") instanceof Map<?, ?> rawBody)) {
            System.err.println("Skipping message without src or body: " + json);
            return;
        }
        Map<String, Object> body = (Map<String, Object>) rawBody;

        if (body.get("in_reply_to") instanceof Number id) {
            handleReply(id.intValue(), body);
            return;
        }
        if (!(body.get("msg_id") instanceof Number id)) {
            System.err.println("Skipping request without msg_id: " + json);
            return;
        }
        int msgId = id.intValue();
        if (!(body.get("type") instanceof String type)) {
            node.error(msgId, src, 12, "malformed request");
            return;
        }

        switch (type) {
            case "init", "proxy", "relay", "batch_echo" -> handleRequest(type, msgId, src, body, node);
            default -> pool.execute(() -> handleRequest(type, msgId, src, body, node));
        }
    }

    static void handleReply(int id, Map<String, Object> body) {
        Main.Pending pending = callbacks.remove(id);
        if (pending != null) {
            pending.callback().accept(body);
            return;
        }
        CompletableFuture<Map<String, Object>> box = waiters.get(id);
        if (box != null) box.complete(body);
    }


    static void handleRequest(String type, int msgId, String src, Map<String, Object> body, Node node) {
        switch (type) {
            case "init" -> {
                node.initialize((String) body.get("node_id"), (List<String>) body.get("node_ids"));
                node.reply(msgId, src, Map.of("type", "init_ok"));
            }
            case "echo" -> node.reply(msgId, src, Map.of("type", "echo_ok", "echo", body.get("echo")));
            case "wait" -> {
                String key = (String) body.get("key");
                try {
                    gate(key).await();
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
                node.reply(msgId, src, Map.of("type", "wait_ok", "key", key));
            }
            case "release" -> {
                String key = (String) body.get("key");
                gate(key).countDown();
                node.reply(msgId, src, Map.of("type", "release_ok", "key", key));
            }
            case "proxy" -> proxy(msgId, src, body, node);
            case "relay" -> relay(msgId, src, body, node);
            case "batch_echo" -> batchEcho(msgId, src, body, node);
            case "pending_count" -> node.reply(msgId,src,Map.of("type","pending_count_ok","count",callbacks.size()));
            case "send_fire_forget" -> {
                String target = (String) body.get("target");
                Map<String,Object> payload = (Map<String, Object>) body.get("payload");
                asyncRpc(node,target,payload,reply -> {});
                node.reply(msgId,src,Map.of("type","send_fire_forget_ok","pending",1));
            }
            case "compute_backoff" -> {
                int maxRetries = (int) body.get("max_retries");
                double baseDelay = (double) body.get("base_delay");
                long total = 0;
                long[] schedule = new long[maxRetries];
                for (int i=0;i<maxRetries;i++){
                    schedule[i] = backOffMs(i,baseDelay*1000);
                    total+=schedule[i];
                }
                node.reply(msgId,src,Map.of("type","compute_backoff_ok","schedule_ms",schedule,"total_ms",total,"retries",maxRetries));
            }
            case "backoff_relay" -> {
                backOffRelay(msgId, src, body, node);
            }
            default -> node.error(msgId, src, 10, "unknown type: " + type);
        }
    }

    static CountDownLatch gate(String key) {
        return gates.computeIfAbsent(key, k -> new CountDownLatch(1));
    }

    static void proxy(int msgId, String src, Map<String, Object> body, Node node) {
        int rpcId = sendRpc(node, (String) body.get("target"), (Map<String, Object>) body.get("inner"));
        pool.execute(() -> {
            Map<String, Object> reply = waitReply(rpcId, 1000);
            if (reply == null) node.error(msgId, src, 0, "RPC timeout");
            else node.reply(msgId, src, Map.of("type", "proxy_ok", "result", reply));
        });
    }

    static void relay(int msgId, String src, Map<String, Object> body, Node node) {
        int maxAttempts = 3;
        String target = (String) body.get("target");
        Map<String, Object> payload = (Map<String, Object>) body.get("payload");
        int firstId = sendRpc(node, target, payload);
        pool.execute(() -> {
            int rpcId = firstId;
            for (int attempt = 1; attempt <= maxAttempts; attempt++) {
                Map<String, Object> reply = waitReply(rpcId,500);
                if (reply != null) {
                    node.reply(msgId, src, Map.of("type", "relay_ok", "attempts", attempt, "result", reply));
                    return;
                }
                if (attempt < maxAttempts) rpcId = sendRpc(node, target, payload);
            }
            node.error(msgId, src, 0, "RPC failed after " + maxAttempts + " attempts");
        });
    }

    static void backOffRelay(int msgId, String src, Map<String, Object> body, Node node) {
        int maxAttempts = 3;
        String target = (String) body.get("target");
        Map<String, Object> payload = (Map<String, Object>) body.get("payload");
        int firstId = sendRpc(node, target, payload);
        pool.execute(() -> {
            int rpcId = firstId;
            long totalMs = 0;
            for (int attempt = 1; attempt <= maxAttempts; attempt++) {
                long delay = backOffMs(attempt,500);
                totalMs+= delay;
                Map<String, Object> reply = waitReply(rpcId,delay);
                if (reply != null) {
                    node.reply(msgId, src, Map.of("type", "backoff_relay_ok", "attempts", attempt, "total_delay_ms", totalMs));
                    return;
                }
                if (attempt < maxAttempts) rpcId = sendRpc(node, target, payload);
            }
            node.error(msgId, src, 0, "RPC failed after " + maxAttempts + " attempts");
        });
    }

    static void batchEcho(int msgId, String src, Map<String, Object> body, Node node) {
        List<Object> values = (List<Object>) body.get("values");
        Object[] results = new Object[values.size()];
        AtomicInteger left = new AtomicInteger(values.size());
        AtomicBoolean failed = new AtomicBoolean(false);

        if (values.isEmpty()) {
            node.reply(msgId, src, Map.of("type", "batch_echo_ok", "results", List.of()));
            return;
        }
        for (int i = 0; i < values.size(); i++) {
            int position = i;
            asyncRpc(node, node.nodeId, Map.of("type", "echo", "echo", values.get(i)), reply -> {
                if(reply == null){
                    if(failed.compareAndSet(false,true)) node.error(msgId,src,0,"RPC Timeout");
                    return;
                }
                results[position] = reply.get("echo");
                if (left.decrementAndGet() == 0) {
                    node.reply(msgId, src, Map.of("type", "batch_echo_ok", "results", Arrays.asList(results)));
                }
            });
        }
    }

    static int sendRpc(Node node, String target, Map<String, Object> body) {
        int id = node.newId();
        waiters.put(id, new CompletableFuture<>());
        node.send(id, target, body);
        return id;
    }

    static Map<String, Object> waitReply(int id, long timeoutMs) {
        try {
            return waiters.get(id).get(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            return null;
        } catch (InterruptedException | ExecutionException e) {
            throw new RuntimeException(e);
        } finally {
            waiters.remove(id);
        }
    }


    static void asyncRpc(Node node, String target, Map<String, Object> body, Consumer<Map<String, Object>> callback) {
        int id = node.newId();
        callbacks.put(id, new Pending(callback,System.nanoTime()));
        node.send(id, target, body);
    }
}
