package io.github.srdrcn.hazelcast.mcp.util;

import java.util.Locale;

/**
 * Minimal lexical inspection of a SQL string: enough to tell, conservatively, whether it is a
 * single SELECT statement. It does not parse SQL; anything it cannot classify is "not a SELECT".
 *
 * <p>Used to enforce read-only mode ("SQL limited to SELECT") and to label audit records with the
 * statement type without logging the statement text.
 */
public final class SqlStatementInspector {

    private SqlStatementInspector() {
    }

    /**
     * The first keyword of the statement in upper case, ignoring leading whitespace, comments and
     * opening parentheses. Empty if there is none.
     */
    public static String firstKeyword(String sql) {
        if (sql == null) {
            return "";
        }
        int i = skipIgnorable(sql, 0, true);
        int start = i;
        while (i < sql.length() && (Character.isLetter(sql.charAt(i)) || sql.charAt(i) == '_')) {
            i++;
        }
        return sql.substring(start, i).toUpperCase(Locale.ROOT);
    }

    /** Whether the text is exactly one statement and that statement starts with SELECT. */
    public static boolean isSingleSelect(String sql) {
        return "SELECT".equals(firstKeyword(sql)) && !hasSecondStatement(sql);
    }

    /** Whether anything other than whitespace and comments follows a top-level semicolon. */
    static boolean hasSecondStatement(String sql) {
        int i = 0;
        int length = sql.length();
        while (i < length) {
            char c = sql.charAt(i);
            if (c == '\'' || c == '"' || c == '`') {
                i = skipQuoted(sql, i, c);
            } else if (c == '-' && i + 1 < length && sql.charAt(i + 1) == '-') {
                i = skipLineComment(sql, i);
            } else if (c == '/' && i + 1 < length && sql.charAt(i + 1) == '*') {
                i = skipBlockComment(sql, i);
            } else if (c == ';') {
                return skipIgnorable(sql, i + 1, false) < length;
            } else {
                i++;
            }
        }
        return false;
    }

    /** Skip whitespace and comments (and '(' when {@code parentheses} is set) starting at {@code from}. */
    private static int skipIgnorable(String sql, int from, boolean parentheses) {
        int i = from;
        int length = sql.length();
        while (i < length) {
            char c = sql.charAt(i);
            if (Character.isWhitespace(c) || (parentheses && c == '(')) {
                i++;
            } else if (c == '-' && i + 1 < length && sql.charAt(i + 1) == '-') {
                i = skipLineComment(sql, i);
            } else if (c == '/' && i + 1 < length && sql.charAt(i + 1) == '*') {
                i = skipBlockComment(sql, i);
            } else {
                break;
            }
        }
        return i;
    }

    private static int skipLineComment(String sql, int from) {
        int end = sql.indexOf('\n', from);
        return end < 0 ? sql.length() : end + 1;
    }

    private static int skipBlockComment(String sql, int from) {
        int end = sql.indexOf("*/", from + 2);
        return end < 0 ? sql.length() : end + 2;
    }

    /** Skip a quoted literal or identifier; a doubled quote inside it is an escaped quote. */
    private static int skipQuoted(String sql, int from, char quote) {
        int i = from + 1;
        int length = sql.length();
        while (i < length) {
            if (sql.charAt(i) == quote) {
                if (i + 1 < length && sql.charAt(i + 1) == quote) {
                    i += 2;
                    continue;
                }
                return i + 1;
            }
            i++;
        }
        return length;
    }
}
