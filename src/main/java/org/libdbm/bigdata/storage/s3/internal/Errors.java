package org.libdbm.bigdata.storage.s3.internal;

import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.core.Ok;
import org.libdbm.bigdata.core.Result;
import org.libdbm.bigdata.storage.Location;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.xml.sax.ErrorHandler;
import org.xml.sax.SAXException;
import org.xml.sax.SAXParseException;

import javax.xml.XMLConstants;
import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.parsers.ParserConfigurationException;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * S3 replies read as XML, and the failures they map to; {@link #retry} says which are transient.
 */
public final class Errors {

    private static final DocumentBuilderFactory FACTORY = factory();

    /**
     * Refuses every problem rather than printing it, so a malformed reply is a value, never a line on stderr.
     */
    private static final ErrorHandler STRICT = new ErrorHandler() {
        @Override
        public void warning(final SAXParseException error) {
        }

        @Override
        public void error(final SAXParseException error) throws SAXException {
            throw error;
        }

        @Override
        public void fatalError(final SAXParseException error) throws SAXException {
            throw error;
        }
    };

    private Errors() {
    }

    private static DocumentBuilderFactory factory() {
        final var factory = DocumentBuilderFactory.newInstance();
        try {
            factory.setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true);
            factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
        } catch (final ParserConfigurationException error) {
            throw new IllegalStateException("The JDK's XML parser cannot refuse a DTD", error);
        }
        factory.setExpandEntityReferences(false);
        factory.setXIncludeAware(false);
        return factory;
    }

    private static synchronized DocumentBuilder builder() {
        try {
            final var builder = FACTORY.newDocumentBuilder();
            builder.setErrorHandler(STRICT);
            return builder;
        } catch (final ParserConfigurationException error) {
            throw new IllegalStateException("The JDK's XML parser cannot be configured", error);
        }
    }

    /**
     * {@code body} parsed as XML. A document with a DTD is refused: S3 never sends one, and entity expansion is a way
     * to exhaust memory.
     *
     * @param body the reply's text
     * @return the root element, or an Err of kind IO {@code S3 response has a DTD} or
     * {@code S3 response is not XML: <reason>}
     */
    public static Result<Element, ErrorDetails> parse(final String body) {
        if (body.contains("<!DOCTYPE") || body.contains("<!ENTITY")) {
            return Result.fail(Kind.IO, "S3 response has a DTD");
        }
        try {
            return Result.ok(builder().parse(new ByteArrayInputStream(body.getBytes(StandardCharsets.UTF_8)))
                    .getDocumentElement());
        } catch (final SAXException | IOException error) {
            return Result.fail(Kind.IO, "S3 response is not XML: " + error.getMessage(), error);
        }
    }

    /**
     * The first child element of {@code parent} named {@code name}.
     *
     * @param parent the element
     * @param name   the child's tag name
     * @return the child, or null when there is none
     */
    public static Element child(final Element parent, final String name) {
        for (var node = parent.getFirstChild(); node != null; node = node.getNextSibling()) {
            if (node.getNodeType() == Node.ELEMENT_NODE && name.equals(node.getNodeName())) {
                return (Element) node;
            }
        }
        return null;
    }

    /**
     * Every child element of {@code parent} named {@code name}, in order.
     *
     * @param parent the element
     * @param name   the children's tag name
     * @return the children
     */
    public static List<Element> children(final Element parent, final String name) {
        final var out = new ArrayList<Element>();
        for (var node = parent.getFirstChild(); node != null; node = node.getNextSibling()) {
            if (node.getNodeType() == Node.ELEMENT_NODE && name.equals(node.getNodeName())) {
                out.add((Element) node);
            }
        }
        return out;
    }

    /**
     * The text of the first child element of {@code parent} named {@code name}.
     *
     * @param parent the element
     * @param name   the child's tag name
     * @return its text, or null when there is no such child
     */
    public static String text(final Element parent, final String name) {
        final var child = child(parent, name);
        return child == null ? null : child.getTextContent();
    }

    /**
     * An S3 error reply's code and message.
     *
     * @param body the reply's text
     * @return the first {@code Error} element's {@code Code} and {@code Message}, or nulls when {@code body} holds
     * none or is not XML
     */
    public static Details details(final String body) {
        if (!body.contains("<Error")) {
            return new Details(null, null);
        }
        if (!(parse(body) instanceof Ok<Element, ErrorDetails>(var root))) {
            return new Details(null, null);
        }
        final var errors = root.getElementsByTagName("Error");
        final var error = "Error".equals(root.getNodeName()) ? root
                : errors.getLength() == 0 ? null : (Element) errors.item(0);
        return error == null ? new Details(null, null) : new Details(text(error, "Code"), text(error, "Message"));
    }

    /**
     * The kind of failure an S3 reply of {@code status} with error {@code code} is.
     *
     * @param status the status code
     * @param code   the error code, or null
     * @return the kind: MISSING, DENIED, CONFLICT, LIMIT, INVALID or IO
     */
    public static Kind kind(final int status, final String code) {
        if ("NoSuchKey".equals(code) || "NoSuchBucket".equals(code) || "NoSuchUpload".equals(code)
                || status == 404) {
            return Kind.MISSING;
        }
        if ("AccessDenied".equals(code) || "SignatureDoesNotMatch".equals(code)
                || "InvalidAccessKeyId".equals(code) || "ExpiredToken".equals(code) || "InvalidToken".equals(code)
                || status == 403) {
            return Kind.DENIED;
        }
        if (status == 412 || status == 409 && "ConditionalRequestConflict".equals(code)) {
            return Kind.CONFLICT;
        }
        if (status == 400 && ("EntityTooLarge".equals(code) || "TooManyParts".equals(code))) {
            return Kind.LIMIT;
        }
        if (status == 400 && ("InvalidArgument".equals(code) || "InvalidRequest".equals(code)
                || "InvalidBucketName".equals(code))) {
            return Kind.INVALID;
        }
        return Kind.IO;
    }

    /**
     * The failure for an S3 {@code operation} on {@code location} that returned {@code status} with {@code body}. The
     * message names the operation, the location and the S3 error code, never credentials or signatures.
     *
     * @param operation what was asked ({@code open}, {@code list}, ...)
     * @param location  where
     * @param status    the reply's status
     * @param body      the reply's text; empty for a {@code HEAD}
     * @return the failure
     */
    public static ErrorDetails failure(final String operation, final Location location, final int status,
                                       final String body) {
        final var details = details(body);
        if ("RequestTimeTooSkewed".equals(details.code())) {
            return new ErrorDetails(Kind.IO, "S3 " + operation + " of " + location
                    + " failed: the local clock differs too much from the server's (RequestTimeTooSkewed)");
        }
        final var reason = new ArrayList<String>(2);
        if (details.code() != null) {
            reason.add(details.code());
        }
        if (details.message() != null) {
            reason.add(details.message());
        }
        return new ErrorDetails(kind(status, details.code()), "S3 " + operation + " of " + location
                + " failed with status " + status + (reason.isEmpty() ? "" : " (" + String.join(": ", reason) + ")"));
    }

    /**
     * Whether an S3 reply of {@code status} with error {@code code} says a conditional request met another in flight
     * on the same key and did not take effect, so even an unsafe one may be sent again.
     *
     * @param status the status code
     * @param code   the error code, or null
     * @return true for 409 {@code ConditionalRequestConflict}
     */
    public static boolean conflicted(final int status, final String code) {
        return status == 409 && "ConditionalRequestConflict".equals(code);
    }

    /**
     * Whether an S3 reply of {@code status} with error {@code code} asks the client to slow down, which a retry
     * meets with a longer backoff.
     *
     * @param status the status code
     * @param code   the error code, or null
     * @return true for 429, for {@code SlowDown}, and for a 503 with no code, as a throttled {@code HEAD} is
     * answered (its reply has no body)
     */
    public static boolean throttled(final int status, final String code) {
        return status == 429 || "SlowDown".equals(code) || status == 503 && code == null;
    }

    /**
     * Whether an S3 reply of {@code status} with error {@code code} is worth retrying.
     *
     * @param status the status code
     * @param code   the error code, or null
     * @return true for 500, 502, 503 and 504, and for {@code SlowDown}, {@code InternalError} and
     * {@code RequestTimeout}; 429 is not
     */
    public static boolean retry(final int status, final String code) {
        return status == 500 || status == 502 || status == 503 || status == 504 || "SlowDown".equals(code)
                || "InternalError".equals(code) || "RequestTimeout".equals(code);
    }

    /**
     * An S3 error reply's code and message.
     *
     * @param code    the {@code Code}, or null
     * @param message the {@code Message}, or null
     */
    public record Details(String code, String message) {
    }
}
