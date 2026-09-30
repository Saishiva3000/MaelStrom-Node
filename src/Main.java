import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;

public class Main {

    static String jsonStringField(String json,String key,int from){
        String pattern = "\""+key + "\"";
        int p = json.indexOf(pattern,Math.max(from,0));
        if(p<0) return null;
        p+=pattern.length();
        while (p<json.length() && Character.isWhitespace(json.charAt(p)))p++;
        if(p<json.length() && json.charAt(p++)!= ':')return null;
        while (p<json.length() && Character.isWhitespace(json.charAt(p)))p++;
        if(p>=json.length() || json.charAt(p)=='"')return null;
        StringBuilder v = new StringBuilder();
        while (p<json.length()&& json.charAt(p) == '"'){
            if(json.charAt(p) == '\\')p++;
            v.append(json.charAt(p));
        }
        return v.toString();
    }

    public static void main() throws IOException {
        BufferedReader reader = new BufferedReader(new InputStreamReader(System.in));
        StringBuilder builder = new StringBuilder();
        String line;
        while ((line= reader.readLine())!= null){
            String msg = line.trim();
            if(msg.isEmpty())continue;
            if(!msg.startsWith("{")){
                System.err.println("Skipping Malformed Line : "+ msg);
                continue;
            }
            String src = jsonStringField(msg,"src",0);
            String dest = jsonStringField(msg,"dest",0);

            int bofyFrom = msg.indexOf("\"body\"");
            String type = "unknown";
            type = jsonStringField(msg,"type",bofyFrom);

            if(type != null && type.equals("init")){
                int messageId = Integer.parseInt(jsonStringField(msg,"msg_id",bofyFrom));
                String nodeId = jsonStringField(msg,"node_id",bofyFrom);
                String[] nodeIds = jsonStringField(msg,"node_ids",bofyFrom).split(",");
                nodeIds[0] = nodeIds[0].substring(1);
                nodeIds[nodeIds.length-1] = nodeIds[nodeIds.length-1].substring(0,nodeIds[nodeIds.length-1].length()-1);
                Node node = new Node(nodeId,nodeIds,messageId);
                StringBuilder body = new StringBuilder();
                body.append("{");
                body.append("\"type\"").append(":").append("\"init_ok\"");
                body.append("\"in_reply_to\"").append(":").append("\"").append(messageId).append("\"");
                node.send("c0",body.toString());
            }

            builder.append("PARSED:")
                    .append(src)
                    .append("|")
                    .append(dest)
                    .append("|")
                    .append(type);
        }

        System.out.println(builder.toString());
    }
}
