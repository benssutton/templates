package com.example.template.persistence.streamstore;

/** One stream row; {@code op} is "upsert" or "delete". */
public record LsmRow(long id, String name, String value, String op) {

    public boolean isDelete() {
        return "delete".equals(op);
    }
}
