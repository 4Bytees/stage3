package com.fourbytees.index.hazelcast;

import com.fourbytees.common.model.Book;
import com.fourbytees.common.model.BookMetadata;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.DataSerializable;

import java.io.IOException;

/**
 * Compact serializable representation of indexed book metadata stored in Hazelcast.
 */
public final class StoredBook implements DataSerializable {
    private int bookId;
    private String title;
    private String author;
    private String language;
    private Integer year;

    public StoredBook() {
    }

    public StoredBook(int bookId, String title, String author, String language, Integer year) {
        this.bookId = bookId;
        this.title = title;
        this.author = author;
        this.language = language;
        this.year = year;
    }

    public static StoredBook fromMetadata(BookMetadata meta) {
        return new StoredBook(meta.bookId(), meta.title(), meta.author(), meta.language(), meta.year());
    }

    public Book toBook() {
        return new Book(bookId, title, author, language, year);
    }

    public int bookId() {
        return bookId;
    }

    public String title() {
        return title;
    }

    public String author() {
        return author;
    }

    public String language() {
        return language;
    }

    public Integer year() {
        return year;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeInt(bookId);
        writeNullableString(out, title);
        writeNullableString(out, author);
        writeNullableString(out, language);
        if (year != null) {
            out.writeBoolean(true);
            out.writeInt(year);
        } else {
            out.writeBoolean(false);
        }
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        this.bookId = in.readInt();
        this.title = readNullableString(in);
        this.author = readNullableString(in);
        this.language = readNullableString(in);
        this.year = in.readBoolean() ? in.readInt() : null;
    }

    private static void writeNullableString(ObjectDataOutput out, String s) throws IOException {
        if (s != null) {
            out.writeBoolean(true);
            out.writeString(s);
        } else {
            out.writeBoolean(false);
        }
    }

    private static String readNullableString(ObjectDataInput in) throws IOException {
        return in.readBoolean() ? in.readString() : null;
    }
}
