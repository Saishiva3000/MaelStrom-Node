import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class Main {

    private final static ObjectMapper mapper = new ObjectMapper();
    private final static ExecutorService executorService = Executors.newCachedThreadPool();
    static final ConcurrentHashMap<String, CountDownLatch> gates = new ConcurrentHashMap<>();
    static final ConcurrentHashMap<Integer,CompletableFuture<Map<String,Object>>> waiters = new ConcurrentHashMap<>();

    static class Node {

        private String nodeId;
        private String[] nodeIds;
        private final AtomicInteger nextMessageId;
        Object lock = new Object();

        public Node() {
            this.nextMessageId = new AtomicInteger(0);
        }

        public Node(String nodeId, String[] nodeIds) {
            this.nodeId = nodeId;
            this.nodeIds = nodeIds;
            this.nextMessageId = new AtomicInteger(0);
        }

        public void  initialize(String nodeId,List<String> nodeIds){
            this.nodeId = nodeId;
            this.nodeIds = nodeIds.toArray(new String[0]);
        }

         void send(String dest, Map<String,Object> body) throws JsonProcessingException {
            body.put("msg_id",this.nextMessageId.incrementAndGet());
            ObjectMapper mapper = new ObjectMapper();
            Map<String,Object> msg = new HashMap<>();
            msg.put("src",nodeId);
            msg.put("dest",dest);
            msg.put("body",body);
            String out = mapper.writeValueAsString(msg);
            synchronized (lock){
                System.out.println(out);
                System.out.flush();
            }
        }
        void error(int msgId,String src,String text,int code){
            Map<String,Object> msg = new HashMap<>();
            msg.put("type","error");
            msg.put("code",code);
            msg.put("text",text);
            try {
                reply(msgId,src,msg);
            } catch (JsonProcessingException e) {
                throw new RuntimeException(e);
            }
        }

         void reply(int msgId,String dest,Map<String,Object> body ) throws JsonProcessingException {
            body.put("in_reply_to",msgId);
            send(dest,body);
        }
    }

    public static void main(String[] args) throws IOException {
        Node node = new Node();
        BufferedReader reader = new BufferedReader(new InputStreamReader(System.in));
        String line;
        while ((line= reader.readLine())!= null){
            String msg = line.trim();
            if(msg.isEmpty())continue;
            if(!msg.startsWith("{")){
                System.err.println("Skipping Malformed Line : "+ msg);
                continue;
            }
            Map<String,Object> json = mapper.readValue(msg,Map.class);
            handleRequest(json,node);
        }
        executorService.shutdown();
    }

    @SuppressWarnings("unchecked")
    static boolean validateMessage(Map<String,Object> msg){
        if(msg.isEmpty())return false;

        for (String tag : List.of("src","dest","body")){
            if(!msg.containsKey(tag)){
                return false;
            }
        }
        Map<String,Object> body = (Map<String, Object>) msg.get("body");
        if(!body.containsKey("type")){
            return false;
        }
        if(!body.containsKey("msg_id")){
            return false;
        }
        return true;
    }

    static CountDownLatch gate(String key){
        return gates.computeIfAbsent(key, k -> new CountDownLatch(1));
    }

    static void handleRequest(Map<String,Object> json,Node node) throws JsonProcessingException {
        Map<String,Object> body = (Map<String,Object>) json.get("body");
        if (body != null && body.containsKey("in_reply_to")) {
            int id = ((Number) body.get("in_reply_to")).intValue();
            CompletableFuture<Map<String,Object>> f = waiters.get(id);
            if (f != null) f.complete(body);                 // null means it came too late: ignore it
            return;
        }
        if(isInitOrProxy(json)){
            processRequest(json,node);
        }else{
            executorService.execute(()-> {
                        try {
                            processRequest(json,node);
                        } catch (JsonProcessingException e) {
                            throw new RuntimeException(e);
                        }
                    }
            );
        }

    }

    static int  sendRpc(Map<String,Object> body, Node node) throws JsonProcessingException{
        String target = body.get("target").toString();
        Map<String,Object> inner = (Map<String, Object>) body.get("inner");
        inner.put("msg_id",node.nextMessageId.incrementAndGet());
        Map<String,Object> request = new HashMap<>();
        request.put("src",node.nodeId);
        request.put("dest",target);
        request.put("body",inner);
        int msgId = (int) inner.get("msg_id");
        String out = mapper.writeValueAsString(request);
        CompletableFuture<Map<String,Object>> future = new CompletableFuture<>();
        waiters.put(msgId,future);
        synchronized (node.lock){
            System.out.println(out);
            System.out.flush();
        }
        return msgId;
    }

    @SuppressWarnings("unchecked")
    static Map<String,Object> waitReply(int msgId) throws ExecutionException, InterruptedException {
        try {
            return waiters.get(msgId).get(1, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            return null;
        }finally {
            waiters.remove(msgId);
        }
    }

    @SuppressWarnings("unchecked")
    private static boolean isInitOrProxy(Map<String, Object> json) {
        Map<String,Object> body = (Map<String, Object>) json.get("body");
        String type = body.get("type").toString();
        return type.equals("init") || type.equals("proxy");
    }

    @SuppressWarnings("unchecked")
    static void processRequest(Map<String,Object> json,Node node) throws JsonProcessingException {
        boolean validationCheck = validateMessage(json);
        if(!validationCheck){
            String src = json.get("src").toString();
            Map<String,Object> body = new HashMap<>();
            body.put("code",12);
            body.put("type","error");
            body.put("text","malformed request");
            int messageId = Integer.parseInt(body.get("msg_id").toString());
            try {
                node.reply(messageId,src,body);
            } catch (JsonProcessingException e) {
                throw new RuntimeException(e);
            }
            return;
        }
        String src = json.get("src").toString();
        String dest = json.get("dest").toString();
        Map<String,Object> body = (Map<String, Object>) json.get("body");
        String type = body.get("type").toString();
        int messageId = Integer.parseInt(body.get("msg_id").toString());
        switch (type){
            case "init":
                String nodeId = body.get("node_id").toString();
                List<String> nodeIds = (ArrayList<String>) body.get("node_ids");
                node.initialize(nodeId,nodeIds);
                Map<String,Object> responseBody = new HashMap<>();
                responseBody.put("type","init_ok");
                try {
                    node.reply(messageId,src,responseBody);
                } catch (JsonProcessingException e) {
                    throw new RuntimeException(e);
                }
                break;

            case "echo":
                String echoMsg = body.get("echo").toString();
                Map<String,Object> echoBody = new HashMap<>();
                echoBody.put("type","echo_ok");
                echoBody.put("echo",echoMsg);
                try {
                    node.reply(messageId,src,echoBody);
                } catch (JsonProcessingException e) {
                    throw new RuntimeException(e);
                }
                break;
            case "wait":
                String waitKey = body.get("key").toString();
                CountDownLatch latch = gate(waitKey);
                try {
                    latch.await();
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
                Map<String,Object> waitBody = new HashMap<>();
                waitBody.put("type","wait_ok");
                waitBody.put("key",waitKey);
                try {
                    node.reply(messageId,src,waitBody);
                } catch (JsonProcessingException e) {
                    throw new RuntimeException(e);
                }
                break;
            case "release":
                String releaseKey = body.get("key").toString();
                CountDownLatch releaseLatch = gate(releaseKey);
                releaseLatch.countDown();
                Map<String,Object> releaseBody = new HashMap<>();
                releaseBody.put("type","release_ok");
                releaseBody.put("key",releaseKey);
                try {
                    node.reply(messageId,src,releaseBody);
                } catch (JsonProcessingException e) {
                    throw new RuntimeException(e);
                }
                break;
            case "proxy":
                int msgId = sendRpc(body,node);
                executorService.execute(() -> {
                    Map<String,Object> proxyInnerResponse = null;
                    try {
                        proxyInnerResponse = waitReply(msgId);
                    } catch (ExecutionException e) {
                        throw new RuntimeException(e);
                    } catch (InterruptedException e) {
                        throw new RuntimeException(e);
                    }
                    if(proxyInnerResponse == null){
                        node.error(messageId,src,"RPC Timeout",0);
                        return;
                    }
                    Map<String,Object> proxyBody= new HashMap<>();
                    proxyBody.put("type","proxy_ok");
                    proxyBody.put("result",proxyInnerResponse);
                    try {
                        node.reply(messageId,src,proxyBody);
                    } catch (JsonProcessingException e) {
                        throw new RuntimeException(e);
                    }
                });
                break;
        }
    }

}
