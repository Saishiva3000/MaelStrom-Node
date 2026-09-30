import java.util.List;

public class Node {

    private String nodeId;
    private String[] nodeIds;
    private int messageId;

    public Node(String nodeId, String[] nodeIds, int messageId) {
        this.nodeId = nodeId;
        this.nodeIds = nodeIds;
        this.messageId = messageId;
    }

    public void send(String dest,String body){
        StringBuilder builder = new StringBuilder();
        builder.append("{");
        builder.append("\"src\"" + ":" + "\"")
                .append(nodeId)
                .append("\"")
                .append(",")
                .append("\"dest\"")
                .append(":")
                .append("\"")
                .append(dest)
                .append("\"");
        builder.append("\"body\""+":"+body);
        System.out.println(builder.toString());
    }

    public int getReplyId(){
        return messageId;
    }
}
