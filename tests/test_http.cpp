#include "http.h"
#include <gtest/gtest.h>

using namespace stanxx;

TEST (Http, ReadsARequest) {
    const auto request = HttpRequest::parse (
    "GET /a%20b?x=1&y HTTP/1.1\r\nHost: me\r\nconnection: a , Close\r\n\r\n");
    ASSERT_TRUE (request);
    EXPECT_EQ (request->method, "GET");
    EXPECT_EQ (request->path, "/a%20b");
    EXPECT_EQ (request->query, "x=1&y");
    EXPECT_FALSE (request->isHttp10);
    EXPECT_EQ (request->headers.get ("host"), "me");
    EXPECT_EQ (request->headers.get ("other"), "");
    EXPECT_TRUE (request->headers.contains ("Connection", "close"));
    EXPECT_FALSE (request->headers.contains ("Connection", "upgrade"));
    EXPECT_EQ (request->headers.count ("HOST"), 1u);

    const auto old = HttpRequest::parse ("HEAD / HTTP/1.0\r\n\r\n");
    ASSERT_TRUE (old);
    EXPECT_TRUE (old->isHttp10);
    EXPECT_EQ (old->query, "");
}

TEST (Http, RefusesRequestsThatAreNotValid) {
    for (const char* text : { "\r\n\r\n", "GET\r\n\r\n", "GET /\r\n\r\n",
         "GET / HTTP/2.0\r\n\r\n", "G ET / HTTP/1.1\r\n\r\n", "G(T / HTTP/1.1\r\n\r\n",
         "GET / HTTP/1.1\r\nno colon\r\n\r\n", "GET / HTTP/1.1\r\nbad name: x\r\n\r\n" }) {
        EXPECT_FALSE (HttpRequest::parse (text)) << text;
    }
}

TEST (Http, FindsTheEndInPieces) {
    const std::string text = "GET / HTTP/1.1\r\n\r\nrest";
    for (size_t size = 0; size < 18; size++) {
        EXPECT_EQ (findHttpEnd (text.substr (0, size), 0), std::string::npos);
        EXPECT_EQ (findHttpEnd (text, size), 18u) << size;
    }
}

TEST (Http, DecodesUrls) {
    EXPECT_EQ (decodeUrl ("/a%20b%2f"), "/a b/");
    EXPECT_EQ (decodeUrl ("a+b"), "a+b");
    EXPECT_FALSE (decodeUrl ("%"));
    EXPECT_FALSE (decodeUrl ("%2"));
    EXPECT_FALSE (decodeUrl ("%zz"));
}

TEST (Http, ReadsOptions) {
    const HttpQuery query ("a=1&b=x+y%21&a=2&bad=%zz&c&=d");
    EXPECT_EQ (query.get ("a"), "1");
    EXPECT_EQ (query.get ("b"), "x y!");
    EXPECT_EQ (query.get ("bad"), "");
    EXPECT_EQ (query.get ("c"), "");
    EXPECT_EQ (query.get ("other"), "");
    EXPECT_EQ (HttpQuery ("").get ("a"), "");
}

TEST (Http, ComparesAndTrims) {
    EXPECT_TRUE (isSameHttp ("Host", "hOST"));
    EXPECT_FALSE (isSameHttp ("Host", "Hosts"));
    EXPECT_EQ (trimHttp (" \ta b\t "), "a b");
    EXPECT_EQ (trimHttp ("  "), "");
    EXPECT_EQ (lowerCaseHttp ("AbC-1"), "abc-1");
    EXPECT_FALSE (isHttpToken (""));
    EXPECT_FALSE (isHttpToken ("a b"));
    EXPECT_TRUE (isHttpToken ("X-Name_1"));
}
