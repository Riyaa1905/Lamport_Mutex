public class Message {
    public enum Type {
        REQUEST,   // Node requests access to critical section
        REPLY,     // Node grants permission
        RELEASE    // Node releases critical section
    }

    private final Type type;
    private final int senderId;
    private final int timestamp;

    public Message(Type type, int senderId, int timestamp) {
        this.type = type;
        this.senderId = senderId;
        this.timestamp = timestamp;
    }

    public Type getType()      { return type; }
    public int getSenderId()   { return senderId; }
    public int getTimestamp()  { return timestamp; }

    @Override
    public String toString() {
        return String.format("[%s | sender=%d | ts=%d]", type, senderId, timestamp);
    }
}
