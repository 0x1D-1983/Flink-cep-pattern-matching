package io.github._0x1d1983;

public class Event {
    private int id;
    private String type;
    private long timestamp;
    
    public Event(int id, String type, long timestamp) {
        this.id = id;
        this.type = type;
        this.timestamp = timestamp;
    }
    public int getId() {
        return id;
    }
    public String getType() {
        return type;
    }
    public long getTimestamp() {
        return timestamp;
    }
    @Override
    public String toString() {
        return "Event{" +
                "id=" + id +
                ", type='" + type + '\'' +
                ", timestamp=" + timestamp +
                '}';
    }
}