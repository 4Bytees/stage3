package com.fourbytees.common.parser;

import com.fourbytees.common.model.BookMetadata;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

public class ParsersTest {

    @Test
    void headerMultilineTitleAndAuthorEnglish() throws Exception {
        String header = "The Project Gutenberg eBook of The History of the Decline and Fall of the\n"
                + "    Roman Empire, Vol. 1\n\n"
                + "Title: The History of the Decline and Fall of the\n"
                + "    Roman Empire, Vol. 1\n"
                + "Author: Edward Gibbon\n"
                + "    Edited by J.B. Bury\n"
                + "Language: English\n"
                + "Release date: October 12, 1997 [eBook #731]\n"
                + "Most recently updated: February 7, 2021\n";
        BookMetadata meta = HeaderParser.parse(731, header);
        assertEquals(731, meta.bookId());
        assertEquals("The History of the Decline and Fall of the Roman Empire, Vol. 1", meta.title());
        assertEquals("Edward Gibbon Edited by J.B. Bury", meta.author());
        assertEquals("en", meta.language());
        assertEquals(1997, meta.year());
    }

    @Test
    void headerSpanish() throws Exception {
        String header = "Title: Don Quijote de la Mancha\nAuthor: Miguel de Cervantes Saavedra\n"
                + "Language: Spanish\nPosting date: July 27, 1999 [EBook #2000]\n";
        BookMetadata meta = HeaderParser.parse(2000, header);
        assertEquals("es", meta.language());
        assertEquals("Don Quijote de la Mancha", meta.title());
    }

    @Test
    void missingFieldsFallBackToUnknown() throws Exception {
        BookMetadata meta = HeaderParser.parse(5, "HEADER_UNKNOWN");
        assertEquals("Unknown", meta.title());
        assertEquals("Unknown", meta.author());
    }

    @Test
    void tokenizerKeepsRealPositionsAndSkipsStopWords() {
        var result = BodyTokenizer.tokenize("The whale and the sea. WHALE!");
        assertEquals(List.of(1, 5), result.postings().get("whale"));
        assertEquals(List.of(4), result.postings().get("sea"));
        assertNull(result.postings().get("the"));
        assertNull(result.postings().get("and"));
    }

    @Test
    void queryTermNormalization() {
        assertEquals(Optional.of("whale"), BodyTokenizer.normalizeQueryTerm("  Whale "));
        assertEquals(Optional.empty(), BodyTokenizer.normalizeQueryTerm("the"));
        assertEquals(Optional.empty(), BodyTokenizer.normalizeQueryTerm("   "));
        assertEquals(Optional.empty(), BodyTokenizer.normalizeQueryTerm(null));
        assertEquals(Optional.empty(), BodyTokenizer.normalizeQueryTerm("the sea"));
        assertEquals(Optional.of("sea"), BodyTokenizer.normalizeQueryTerm("sea the"));
    }
}
