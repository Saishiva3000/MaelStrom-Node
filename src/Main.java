import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class Main {

    private final static ObjectMapper mapper = new ObjectMapper();
    private final static ExecutorService executorService = Executors.newFixedThreadPool(Runtime.getRuntime().availableProcessors());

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
            body.put("msg_id",this.nextMessageId);
            this.nextMessageId.getAndIncrement();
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

         void reply(int msgId,String dest,Map<String,Object> body ) throws JsonProcessingException {
            body.put("in_reply_to",msgId);
            send(dest,body);
        }
    }

    public static void main() throws IOException {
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
        return true;
    }

    static void handleRequest(Map<String,Object> json,Node node) throws JsonProcessingException {
            executorService.execute(()-> {
                processRequest(json,node);
            }
            );

    }
    @SuppressWarnings("unchecked")
    static void processRequest(Map<String,Object> json,Node node){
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
        }
    }
}
