// Checks for the official Go client, see ../run.py.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/nats.go/micro"
)

const wait = 5 * time.Second

func url(server string) string { return "nats://" + os.Getenv("NATS_"+server) }

func must[T any](value T, err error) T {
	if err != nil {
		panic(err)
	}
	return value
}

func connect(server string, options ...nats.Option) *nats.Conn {
	options = append([]nats.Option{nats.ErrorHandler(func(*nats.Conn, *nats.Subscription, error) {})}, options...)
	return must(nats.Connect(url(server), options...))
}

// Prints one line with the result, or with the error that a function panics with.
func check(name string, f func() any) {
	defer func() {
		if r := recover(); r != nil {
			fmt.Printf("%s: failed: %v\n", name, r)
		}
	}()
	fmt.Printf("%s: %v\n", name, f())
}

func texts(sub *nats.Subscription, count int) []string {
	var result []string
	for range count {
		m := must(sub.NextMsg(wait))
		result = append(result, fmt.Sprintf("%s %s %q", m.Subject, m.Reply, m.Data))
	}
	return result
}

// Returns the values with these names, such as "server.name".
func pick(data []byte, paths ...string) []any {
	var all any
	if err := json.Unmarshal(data, &all); err != nil {
		panic(fmt.Sprintf("%v in %s", err, data))
	}
	var result []any
	for _, path := range paths {
		value := all
		for name := range strings.SplitSeq(path, ".") {
			if list, ok := value.([]any); ok && len(list) > 0 {
				value = list[0]
			}
			fields, _ := value.(map[string]any)
			value = fields[name]
		}
		result = append(result, value)
	}
	return result
}

// The system account, and the pages with the same numbers.
func system(connect func(user string) *nats.Conn) {
	admin, b := connect("admin"), connect("b")
	defer admin.Close()
	defer b.Close()
	ask := func(c *nats.Conn, subject, data string) []byte {
		return must(c.Request(subject, []byte(data), wait)).Data
	}
	id := admin.ConnectedServerId()

	check("system events", func() any {
		sub := must(admin.SubscribeSync("$SYS.ACCOUNT.A.>"))
		defer sub.Unsubscribe()
		admin.Flush()
		a := connect("a")
		a.Publish("x", []byte("hello"))
		a.Flush()
		a.Close()
		var result []any
		for range 4 {
			m := must(sub.NextMsg(wait))
			result = append(result, m.Subject, pick(m.Data, "type", "server.name", "conns", "client.user",
				"client.acc", "client.lang", "client.kind", "reason", "sent.msgs", "sent.bytes"))
		}
		return result
	})
	check("system event of a wrong login", func() any {
		sub := must(admin.SubscribeSync("$SYS.SERVER." + id + ".CLIENT.AUTH.ERR"))
		defer sub.Unsubscribe()
		admin.Flush()
		_, err := nats.Connect(url("SYSTEM"), nats.UserInfo("eve", "x"))
		return []any{err, pick(must(sub.NextMsg(wait)).Data, "client.user", "client.acc", "reason")}
	})

	a := connect("a")
	defer a.Close()
	check("user info", func() any {
		var result []any
		for _, c := range []*nats.Conn{admin, a, b} {
			result = append(result, pick(ask(c, "$SYS.REQ.USER.INFO", ""), "data.user", "data.account", "data.permissions"))
		}
		return result
	})
	js := must(jetstream.New(a))
	must(js.CreateStream(context.Background(), jetstream.StreamConfig{Name: "ONE", Subjects: []string{"one"}}))
	must(js.Publish(context.Background(), "one", []byte("hello")))
	must(a.SubscribeSync("watched.*"))
	a.Flush()
	check("system requests", func() any {
		var result []any
		for _, r := range []struct{ subject, data, paths string }{
			{"SERVER.PING", "", "server.name statsz.connections statsz.active_accounts"},
			{"SERVER.PING.IDZ", "", "name host"},
			{"SERVER." + id + ".VARZ", "", "data.server_name data.connections data.system_account data.max_payload"},
			{"SERVER.PING.CONNZ", `{"acc":"A","auth":true,"subscriptions":true}`,
				"data.total data.limit data.connections.authorized_user data.connections.account data.connections.lang"},
			{"SERVER.PING.JSZ", `{"streams":true,"config":true}`,
				"data.streams data.messages data.account_details.name data.account_details.stream_detail.config.subjects"},
			{"SERVER.PING.HEALTHZ", "", "data"},
			{"SERVER.PING.ACCOUNTZ", "", "data.system_account"},
			{"SERVER.PING.CONNZ", `{"sort":"wrong"}`, "data error"},
			{"SERVER.PING.CONNZ", `{"sort":""}`, "data.total error"},
			{"ACCOUNT.A.CONNZ", "", "data.total data.connections.lang"},
			{"ACCOUNT.A.SUBSZ", `{"test":"watched.x"}`, "data.total data.subscriptions_list.subject"},
			{"ACCOUNT.A.INFO", "", "data.account_name data.client_connections data.jetstream_enabled"},
			{"ACCOUNT.A.JSZ", "", "data.name"},
			{"ACCOUNT.B.JSZ", "", "data error"},
			{"ACCOUNT.NONE.INFO", "", "data error"},
			{"ACCOUNT.A.CONNS", "", "acc conns"},
			{"ACCOUNT.PING.STATZ", `{"accounts":["A"]}`, "data.account_statz.acc data.account_statz.conns"},
		} {
			result = append(result, pick(ask(admin, "$SYS.REQ."+r.subject, r.data), strings.Fields(r.paths)...))
		}
		return result
	})
	check("system requests of others", func() any {
		var result []any
		for _, subject := range []string{"SERVER.PING", "SERVER.PING.VARZ", "ACCOUNT.A.INFO"} {
			_, err := b.Request("$SYS.REQ."+subject, nil, wait)
			result = append(result, err)
		}
		connections := ask(b, "$SYS.REQ.SERVER.PING.CONNZ", `{"auth":true}`)
		statistics := ask(b, "$SYS.REQ.ACCOUNT.PING.STATZ", "")
		return append(result, pick(connections, "data.total", "data.connections.authorized_user"),
			pick(statistics, "data.account_statz.acc"))
	})
	check("disconnect with a system request", func() any {
		closed := make(chan error, 1)
		c := must(nats.Connect(url("SYSTEM"), nats.UserInfo("b", "p"), nats.NoReconnect(),
			nats.ClosedHandler(func(c *nats.Conn) { closed <- c.LastError() })))
		request := fmt.Sprintf(`{"cid":%d}`, must(c.GetClientID()))
		answer := pick(ask(admin, "$SYS.REQ.SERVER."+id+".KICK", request), "server.name", "error")
		<-closed
		return append(answer, pick(ask(admin, "$SYS.REQ.SERVER."+id+".KICK", request), "error"))
	})
	check("pages", func() any {
		var result []any
		for _, page := range []struct{ path, paths string }{
			{"/varz", "server_name connections max_payload"},
			{"/connz?acc=A&auth=true", "total connections.authorized_user"},
			{"/connz?state=closed&user=eve&auth=1", "total connections.reason"},
			{"/subsz?acc=A&subs=1&test=watched.x", "total subscriptions_list.subject"},
			{"/accountz?acc=A", "account_detail.account_name"},
			{"/accstatz?unused=1", "account_statz.leafnodes"},
			{"/jsz?acc=A&streams=1", "messages account_details.stream_detail.name account_details.stream_detail.state.messages"},
			{"/healthz?account=A&stream=ONE", "status"},
			{"/healthz?account=A&stream=TWO", "status error"},
			{"/routez", "num_routes"},
			{"/leafz", "leafnodes"},
		} {
			response := must(http.Get("http://" + os.Getenv("NATS_HTTP_SYSTEM") + page.path))
			var body bytes.Buffer
			must(body.ReadFrom(response.Body))
			response.Body.Close()
			result = append(result, response.StatusCode, response.Header.Get("Content-Type"),
				pick(body.Bytes(), strings.Fields(page.paths)...))
		}
		for _, path := range []string{"/", "/none", "/connz?limit=x"} {
			response := must(http.Get("http://" + os.Getenv("NATS_HTTP_SYSTEM") + path))
			response.Body.Close()
			result = append(result, response.StatusCode, response.Header.Get("Content-Type"))
		}
		return result
	})
}

func main() {
	nc := connect("OPEN")
	other := connect("OPEN")

	check("server", func() any {
		return fmt.Sprint(nc.HeadersSupported(), nc.MaxPayload(), nc.AuthRequired(), nc.TLSRequired(),
			nc.ConnectedServerId() == other.ConnectedServerId(), len(nc.ConnectedServerId()))
	})
	check("publish and subscribe", func() any {
		sub := must(nc.SubscribeSync("ps.a"))
		nc.Flush()
		other.Publish("ps.a", []byte("hello"))
		other.Publish("ps.a", nil)
		other.PublishRequest("ps.a", "reply.to", []byte{0, 13, 10, 255})
		return texts(sub, 3)
	})
	check("wildcards", func() any {
		one := must(nc.SubscribeSync("wild.*.x"))
		rest := must(nc.SubscribeSync("wild.>"))
		nc.Flush()
		for _, s := range []string{"wild", "wild.a", "wild.a.x", "wild.a.b.x"} {
			other.Publish(s, nil)
		}
		other.Flush()
		return fmt.Sprint(texts(one, 1), texts(rest, 3))
	})
	check("order of 20000 messages", func() any {
		sub := must(nc.SubscribeSync("order"))
		nc.Flush()
		for i := range 20000 {
			other.Publish("order", fmt.Append(nil, i))
		}
		for i := range 20000 {
			if m := must(sub.NextMsg(wait)); string(m.Data) != fmt.Sprint(i) {
				return fmt.Sprintf("got %s at %d", m.Data, i)
			}
		}
		return "kept"
	})
	check("queue group", func() any {
		var total, plain atomic.Int32
		var busy sync.Map
		for i := range 3 {
			must(nc.QueueSubscribe("queue.a", "workers", func(*nats.Msg) { total.Add(1); busy.Store(i, true) }))
		}
		must(nc.Subscribe("queue.*", func(*nats.Msg) { plain.Add(1) }))
		nc.Flush()
		for range 300 {
			other.Publish("queue.a", nil)
		}
		other.Flush()
		nc.Flush()
		time.Sleep(200 * time.Millisecond)
		members := 0
		busy.Range(func(any, any) bool { members++; return true })
		return fmt.Sprint(total.Load(), " ", plain.Load(), " ", members)
	})
	check("request and reply", func() any {
		must(nc.Subscribe("service", func(m *nats.Msg) { m.Respond(append([]byte("re: "), m.Data...)) }))
		nc.Flush()
		return string(must(other.Request("service", []byte("x"), wait)).Data)
	})
	check("old style request", func() any {
		old := connect("OPEN", nats.UseOldRequestStyle())
		defer old.Close()
		return string(must(old.Request("service", []byte("y"), wait)).Data)
	})
	check("request without responders", func() any {
		_, err := other.Request("nobody", nil, wait)
		return err
	})
	check("headers", func() any {
		sub := must(nc.SubscribeSync("headers"))
		nc.Flush()
		m := nats.NewMsg("headers")
		m.Header.Add("A", "1")
		m.Header.Add("A", "2")
		m.Header.Add("Long", strings.Repeat("x", 3000))
		m.Data = []byte("body")
		other.PublishMsg(m)
		got := must(sub.NextMsg(wait))
		return fmt.Sprint(got.Header.Values("A"), len(got.Header.Get("Long")), string(got.Data))
	})
	check("unsubscribe after 3", func() any {
		sub := must(nc.SubscribeSync("max"))
		sub.AutoUnsubscribe(3)
		nc.Flush()
		for range 5 {
			other.Publish("max", nil)
		}
		other.Flush()
		texts(sub, 3)
		_, err := sub.NextMsg(300 * time.Millisecond)
		return err
	})
	check("unsubscribe", func() any {
		sub := must(nc.SubscribeSync("gone"))
		sub.Unsubscribe()
		nc.Flush()
		_, err := other.Request("gone", nil, wait)
		return err
	})
	check("no echo", func() any {
		quiet := connect("OPEN", nats.NoEcho())
		defer quiet.Close()
		sub := must(quiet.SubscribeSync("echo"))
		quiet.Publish("echo", []byte("own"))
		quiet.Flush()
		other.Publish("echo", []byte("other"))
		return texts(sub, 1)
	})
	check("largest payload", func() any {
		sub := must(nc.SubscribeSync("large"))
		nc.Flush()
		data := bytes.Repeat([]byte("0123456789abcdef"), int(nc.MaxPayload())/16)
		other.Publish("large", data)
		return bytes.Equal(must(sub.NextMsg(wait)).Data, data)
	})
	check("drain", func() any {
		draining := connect("OPEN")
		var count atomic.Int32
		closed := make(chan bool)
		draining.SetClosedHandler(func(*nats.Conn) { close(closed) })
		must(draining.Subscribe("drain", func(*nats.Msg) { time.Sleep(100 * time.Microsecond); count.Add(1) }))
		draining.Flush()
		for range 1000 {
			other.Publish("drain", nil)
		}
		other.Flush()
		draining.Drain()
		<-closed
		return count.Load()
	})
	check("round trip time", func() any { return must(nc.RTT()) > 0 })
	check("services", func() any {
		service := must(micro.AddService(nc, micro.Config{Name: "math", Version: "1.0.0"}))
		service.AddEndpoint("double", micro.HandlerFunc(func(r micro.Request) { r.Respond(append(r.Data(), r.Data()...)) }))
		nc.Flush()
		answer := string(must(other.Request("double", []byte("ab"), wait)).Data)
		ping := string(must(other.Request("$SRV.PING.math", nil, wait)).Data)
		return fmt.Sprint(answer, " ", strings.Contains(ping, `"name":"math"`))
	})

	errorsOf := func(server string, act func(*nats.Conn)) []string {
		var mutex sync.Mutex
		var found []string
		c := connect(server, nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			mutex.Lock()
			defer mutex.Unlock()
			found = append(found, err.Error())
		}))
		defer c.Close()
		act(c)
		c.Flush()
		time.Sleep(200 * time.Millisecond)
		mutex.Lock()
		defer mutex.Unlock()
		return found
	}
	check("invalid publish subject", func() any {
		return errorsOf("OPEN", func(c *nats.Conn) { c.Publish("a.*", nil) })
	})
	check("subscription limit", func() any {
		return errorsOf("LIMITS", func(c *nats.Conn) {
			for i := range 4 {
				c.SubscribeSync(fmt.Sprint("s", i))
			}
		})
	})
	check("payload limit", func() any {
		c := connect("LIMITS")
		defer c.Close()
		return fmt.Sprint(c.MaxPayload(), " ", c.Publish("a", make([]byte, 1024)), " ", c.Publish("a", make([]byte, 1025)))
	})
	check("connection limit", func() any {
		for range 3 {
			defer connect("LIMITS").Close()
		}
		// Not the text: nats-server often closes before the client can read it.
		_, err := nats.Connect(url("LIMITS"))
		return err != nil
	})

	nkey := func(name string) nats.Option {
		return must(nats.NkeyOptionFromSeed(os.Getenv("NATS_SEED_OF_" + name)))
	}
	for _, login := range []struct {
		name, server string
		options      []nats.Option
	}{
		{"user", "USER", []nats.Option{nats.UserInfo("bob", "s3cret")}},
		{"wrong password", "USER", []nats.Option{nats.UserInfo("bob", "x")}},
		{"no user", "USER", nil},
		{"token", "TOKEN", []nats.Option{nats.Token("t0ken")}},
		{"wrong token", "TOKEN", []nats.Option{nats.Token("x")}},
		{"encrypted password", "USERS", []nats.Option{nats.UserInfo("admin", "s3cret")}},
		{"wrong encrypted password", "USERS", []nats.Option{nats.UserInfo("admin", "x")}},
		{"unknown user", "USERS", []nats.Option{nats.UserInfo("eve", "a")}},
		{"default user", "USERS", nil},
		{"nkey", "NKEY", []nats.Option{nkey("USER")}},
		{"unknown nkey", "NKEY", []nats.Option{nkey("STRANGER")}},
		{"wrong signature", "NKEY", []nats.Option{nats.Nkey(os.Getenv("NATS_KEY_OF_USER"),
			func([]byte) ([]byte, error) { return make([]byte, 64), nil })}},
		{"password next to nkeys", "NKEY", []nats.Option{nats.UserInfo("bob", "b")}},
		{"no nkey", "NKEY", nil},
		{"default nkey", "NKEY_DEFAULT", nil},
	} {
		check("login with "+login.name, func() any {
			c, err := nats.Connect(url(login.server), login.options...)
			if err != nil {
				return fmt.Sprint(err, errors.Is(err, nats.ErrAuthorization))
			}
			defer c.Close()
			return fmt.Sprint(c.Flush(), " ", c.AuthRequired())
		})
	}

	system(func(user string) *nats.Conn { return connect("SYSTEM", nats.UserInfo(user, "p")) })

	webSocket := func(scheme, server string, options ...nats.Option) (*nats.Conn, error) {
		return nats.Connect(scheme+"://"+os.Getenv("NATS_WS_"+server), options...)
	}
	header := func(name, value string) nats.Option {
		return nats.WebSocketConnectionHeaders(http.Header{name: {value}})
	}
	for _, login := range []struct {
		name    string
		options []nats.Option
	}{
		{"user", []nats.Option{nats.UserInfo("bob", "b")}},
		{"wrong password", []nats.Option{nats.UserInfo("bob", "x")}},
		{"user for websocket", []nats.Option{nats.UserInfo("web", "w")}},
		{"user for others", []nats.Option{nats.UserInfo("tcp", "t")}},
		{"default user", nil},
		{"cookies", []nats.Option{header("Cookie", "user=web; pass=w")}},
		{"wrong cookies", []nats.Option{header("Cookie", "user=web; pass=x")}},
		{"page from elsewhere", []nats.Option{header("Origin", "http://example.com")}},
		{"compression", []nats.Option{nats.Compression(true)}},
	} {
		check("websocket login with "+login.name, func() any {
			c, err := webSocket("ws", "WEBSOCKET", login.options...)
			if err != nil {
				return fmt.Sprint(err, errors.Is(err, nats.ErrAuthorization))
			}
			defer c.Close()
			return fmt.Sprint(c.Flush(), " ", c.AuthRequired())
		})
	}
	check("user for websocket without it", func() any {
		_, err := nats.Connect(url("WEBSOCKET"), nats.UserInfo("web", "w"))
		return err
	})
	for _, scheme := range []string{"ws", "wss"} {
		check("messages with "+scheme, func() any {
			server, login := "WEBSOCKET", nats.UserInfo("bob", "b")
			options := []nats.Option{login}
			if scheme == "wss" {
				server = "WEBSOCKET_TLS"
				options = append(options, nats.RootCAs(os.Getenv("NATS_CA_CERT")))
			}
			web, plain := must(webSocket(scheme, server, options...)), connect(server, login)
			defer web.Close()
			defer plain.Close()
			sub := must(web.SubscribeSync("a"))
			must(plain.Subscribe("echo", func(m *nats.Msg) { m.Respond(m.Data) }))
			web.Flush()
			plain.Flush()
			data := bytes.Repeat([]byte("0123456789abcdef"), int(web.MaxPayload())/16)
			answer := must(web.Request("echo", data, wait))
			for i := range 5000 {
				plain.Publish("a", fmt.Append(nil, i))
			}
			for i := range 5000 {
				if m := must(sub.NextMsg(wait)); string(m.Data) != fmt.Sprint(i) {
					return fmt.Sprintf("got %s at %d", m.Data, i)
				}
			}
			_, err := web.Request("nobody", nil, wait)
			return fmt.Sprint(bytes.Equal(answer.Data, data), " ", web.TLSRequired(), " ", err)
		})
	}

	// Returns the errors that a user gets.
	refused := func(user, password string, act func(*nats.Conn)) []string {
		found := make(chan string, 10)
		c := connect("USERS", nats.UserInfo(user, password),
			nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
				found <- fmt.Sprint(err, errors.Is(err, nats.ErrPermissionViolation))
			}))
		defer c.Close()
		act(c)
		c.Flush()
		time.Sleep(100 * time.Millisecond)
		result := []string{}
		for len(found) > 0 {
			result = append(result, <-found)
		}
		return result
	}
	check("publish permissions", func() any {
		return refused("app", "a", func(c *nats.Conn) {
			for _, subject := range []string{"app.a", "app", "other", "service"} {
				c.Publish(subject, nil)
			}
		})
	})
	check("subscribe permissions", func() any {
		return refused("app", "a", func(c *nats.Conn) {
			for _, subject := range []string{"app.a", "app.*", "app.>", "app.secret", "other"} {
				c.SubscribeSync(subject)
			}
			c.QueueSubscribeSync("work", "workers")
			c.QueueSubscribeSync("work", "others")
		})
	})
	check("default permissions", func() any {
		return refused("", "", func(c *nats.Conn) { c.Publish("private", nil) })
	})
	check("denied subjects in a wildcard", func() any {
		c, admin := connect("USERS", nats.UserInfo("app", "a")), connect("USERS", nats.UserInfo("admin", "s3cret"))
		defer c.Close()
		defer admin.Close()
		sub := must(c.SubscribeSync("app.*"))
		c.Flush()
		admin.Publish("app.secret", nil)
		admin.Publish("app.a", nil)
		return texts(sub, 1)
	})
	check("allowed responses", func() any {
		app := connect("USERS", nats.UserInfo("app", "a"))
		defer app.Close()
		return refused("service", "s", func(c *nats.Conn) {
			c.Subscribe("service", func(m *nats.Msg) {
				m.Respond([]byte("one"))
				m.Respond([]byte("two"))
			})
			c.Flush()
			for range 3 {
				fmt.Printf("answer: %s\n", must(app.Request("service", nil, wait)).Data)
			}
			c.Publish("other", nil)
		})[3:]
	})

	check("separate accounts", func() any {
		clients := []*nats.Conn{}
		subs := []*nats.Subscription{}
		for _, user := range []string{"a", "a2", "b"} {
			c := connect("ACCOUNTS", nats.UserInfo(user, "p"))
			defer c.Close()
			clients = append(clients, c)
			subs = append(subs, must(c.SubscribeSync("x")))
			c.Flush()
		}
		for i, c := range clients {
			c.Publish("x", []byte(fmt.Sprint("from ", i)))
			c.Flush()
		}
		_, err := clients[2].Request("nobody", nil, wait)
		clients[0].QueueSubscribe("nobody", "q", func(m *nats.Msg) { m.Respond(nil) })
		clients[0].Flush()
		_, same := clients[1].Request("nobody", nil, wait)
		_, different := clients[2].Request("nobody", nil, wait)
		return fmt.Sprint(texts(subs[0], 2), texts(subs[1], 2), texts(subs[2], 1), err, same, different)
	})
	check("sharing between accounts", func() any {
		a, b := connect("SHARING", nats.UserInfo("a", "p")), connect("SHARING", nats.UserInfo("b", "p"))
		defer a.Close()
		defer b.Close()
		news := must(b.SubscribeSync("a.news.*"))
		b.Flush()
		a.Publish("news.x", []byte("hello"))
		a.Flush()
		_, nobody := b.Request("ask.x", nil, wait)
		var info string
		a.QueueSubscribe("help.*", "q", func(m *nats.Msg) {
			// The rest is the round trip time.
			info = strings.Split(m.Header.Get("Nats-Request-Info"), ",")[0] + m.Header.Get("A")
			m.Respond([]byte(m.Subject + " " + string(m.Data)))
		})
		a.Subscribe("many", func(m *nats.Msg) {
			for _, text := range []string{"1", "2", "", "3"} {
				m.Respond([]byte(text))
			}
		})
		a.Flush()
		one := must(b.RequestMsg(&nats.Msg{Subject: "ask.x", Header: nats.Header{"A": {"b"}}, Data: []byte("one")}, wait))
		mapped := must(b.Request("old", []byte("two"), wait))
		inbox := must(b.SubscribeSync("answers"))
		b.PublishRequest("many", "answers", nil)
		b.Flush()
		a.Flush()
		return fmt.Sprint(texts(news, 1), nobody, string(one.Data), " ", string(mapped.Data), info, texts(inbox, 3))
	})
	check("limits of an account", func() any {
		found := make(chan error, 10)
		c := connect("ACCOUNTS", nats.UserInfo("small", "p"),
			nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) { found <- err }))
		defer c.Close()
		c.Flush()
		time.Sleep(100 * time.Millisecond)
		_, full := nats.Connect(url("ACCOUNTS"), nats.UserInfo("small", "p"))
		size := c.MaxPayload()
		tooLarge := c.Publish("x", make([]byte, 11))
		c.SubscribeSync("x")
		c.SubscribeSync("y")
		c.Flush()
		return fmt.Sprint(full != nil, " ", size, " ", tooLarge, " ", <-found)
	})

	authority := nats.RootCAs(os.Getenv("NATS_CA_CERT"))
	certificate := nats.ClientCert(os.Getenv("NATS_CLIENT_CERT"), os.Getenv("NATS_CLIENT_KEY"))
	for _, tls := range []struct {
		name, server string
		options      []nats.Option
	}{
		{"tls", "TLS", []nats.Option{authority}},
		{"tls with a certificate", "TLS_VERIFY", []nats.Option{authority, certificate}},
		{"tls before info", "TLS_FIRST", []nats.Option{authority, nats.TLSHandshakeFirst()}},
		{"optional tls", "TLS_OPTIONAL", []nats.Option{authority}},
		{"optional tls, not used", "TLS_OPTIONAL", nil},
	} {
		check(tls.name, func() any {
			c := connect(tls.server, tls.options...)
			defer c.Close()
			sub := must(c.SubscribeSync("a"))
			data := bytes.Repeat([]byte("0123456789abcdef"), int(c.MaxPayload())/16)
			for range 20 {
				c.Publish("a", data)
				c.Publish("a", []byte("x"))
			}
			same := true
			for range 20 {
				same = same && bytes.Equal(must(sub.NextMsg(wait)).Data, data)
				same = same && string(must(sub.NextMsg(wait)).Data) == "x"
			}
			_, err := c.TLSConnectionState()
			return fmt.Sprint(same, " ", c.TLSRequired(), " ", err)
		})
	}
	streams(jetstream.MemoryStorage, jetstream.FileStorage)
	streams(jetstream.FileStorage, jetstream.MemoryStorage)
	buckets(jetstream.MemoryStorage)
	buckets(jetstream.FileStorage)
	consumers()
	check("user from the certificate", func() any {
		errs := make(chan error, 1)
		c := connect("TLS_MAP", authority, certificate,
			nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) { errs <- err }))
		defer c.Close()
		c.Publish("a", nil)
		c.Publish("b", nil)
		return <-errs
	})
	check("tls with an unknown authority", func() any {
		_, err := nats.Connect(url("TLS"))
		return err
	})
	check("tls without a certificate", func() any {
		_, err := nats.Connect(url("TLS_VERIFY"), authority)
		// Not the text: it depends on how far the client got.
		return err != nil
	})

	check("lame duck mode", func() any {
		warned, closed := make(chan bool, 1), make(chan bool, 1)
		c := connect("LAME_DUCK", nats.NoReconnect(),
			nats.LameDuckModeHandler(func(*nats.Conn) { warned <- true }),
			nats.ClosedHandler(func(*nats.Conn) { closed <- true }))
		defer c.Close()
		c.Flush()
		time.Sleep(100 * time.Millisecond)
		fmt.Println("@lame_duck")
		<-warned
		stillWorks := c.Flush()
		<-closed
		return fmt.Sprint("warned, then ", stillWorks, ", then closed")
	})
	check("reconnect", func() any {
		reconnected := make(chan bool, 1)
		c := connect("RESTART", nats.ReconnectWait(50*time.Millisecond), nats.MaxReconnects(-1),
			nats.ReconnectHandler(func(*nats.Conn) { reconnected <- true }))
		defer c.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		js := must(jetstream.New(c))
		must(js.CreateStream(ctx, jetstream.StreamConfig{Name: "KEPT", Subjects: []string{"kept"}, Storage: jetstream.FileStorage}))
		for i := range 5 {
			must(js.Publish(ctx, "kept", fmt.Append(nil, i), jetstream.WithMsgID(fmt.Sprint(i))))
		}
		must(0, must(js.Stream(ctx, "KEPT")).DeleteMsg(ctx, 2))
		sub := must(c.SubscribeSync("again"))
		c.Flush()
		stream := must(js.Stream(ctx, "KEPT"))
		consumer := must(stream.CreateConsumer(ctx, jetstream.ConsumerConfig{Durable: "worker", AckPolicy: jetstream.AckExplicitPolicy, Description: "text"}))
		must(0, must(consumer.Next()).DoubleAck(ctx))
		must(consumer.Next())
		created := must(consumer.Info(ctx)).Created
		id := c.ConnectedServerId()
		fmt.Println("@restart")
		<-reconnected
		c.Publish("again", []byte("back"))
		result := fmt.Sprint(texts(sub, 1), id != c.ConnectedServerId())
		stream = must(js.Stream(ctx, "KEPT"))
		consumer = must(stream.Consumer(ctx, "worker"))
		i := must(consumer.Info(ctx))
		result += fmt.Sprint(i.Created.Equal(created), i.Config.Description, i.Delivered.Stream, i.AckFloor.Stream, i.NumAckPending, i.NumPending,
			describe(must(consumer.Next())))
		state := must(stream.Info(ctx, jetstream.WithDeletedDetails(true))).State
		again := must(js.Publish(ctx, "kept", nil, jetstream.WithMsgID("4")))
		next := must(js.Publish(ctx, "kept", nil))
		return fmt.Sprint(result, state.Msgs, state.Bytes, state.Deleted, string(must(stream.GetMsg(ctx, 5)).Data),
			again.Sequence, again.Duplicate, next.Sequence)
	})
	check("context", func() any {
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		must(nc.SubscribeSync("slow"))
		nc.Flush()
		_, err := other.RequestWithContext(ctx, "slow", nil)
		return err
	})
	fmt.Println("done")
}

// The other storage is only for errors.
func streams(storage, other jetstream.StorageType) {
	kind := storage.String()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c := connect("JETSTREAM")
	defer c.Close()
	js := must(jetstream.New(c))
	state := func(s jetstream.Stream, options ...jetstream.StreamInfoOpt) string {
		i := must(s.Info(ctx, options...)).State
		return fmt.Sprint(i.Msgs, i.Bytes, i.FirstSeq, i.LastSeq, i.NumSubjects, i.NumDeleted, i.Deleted, i.Subjects)
	}
	config := jetstream.StreamConfig{Name: "GO", Subjects: []string{"go.*"}, Storage: storage,
		MaxMsgsPerSubject: 100, Duplicates: time.Minute, Metadata: map[string]string{"a": "b"}}

	check("create a stream in "+kind, func() any {
		i := must(js.CreateStream(ctx, config)).CachedInfo()
		return fmt.Sprint(i.Config.Subjects, i.Config.MaxMsgs, i.Config.Duplicates, i.Config.Replicas, i.Config.Metadata["a"], i.State.Msgs)
	})
	check("store 10000 messages in "+kind, func() any {
		var last jetstream.PubAckFuture
		for i := range 10000 {
			last = must(js.PublishAsync(fmt.Sprintf("go.%d", i%200), fmt.Append(nil, i)))
		}
		<-js.PublishAsyncComplete()
		ack := <-last.Ok()
		return fmt.Sprint(ack.Stream, ack.Sequence, state(must(js.Stream(ctx, "GO"))))
	})
	stream := must(js.Stream(ctx, "GO"))
	check("read stored messages in "+kind, func() any {
		first := must(stream.GetMsg(ctx, 1))
		last := must(stream.GetLastMsgForSubject(ctx, "go.7"))
		next := must(stream.GetMsg(ctx, 2, jetstream.WithGetMsgSubject("go.5")))
		_, err := stream.GetMsg(ctx, 99999)
		return fmt.Sprintf("%s %s, %d %s, %d, %v, %v", first.Subject, first.Data, last.Sequence, last.Data, next.Sequence,
			time.Since(first.Time) < time.Minute, err)
	})
	check("delete and purge messages in "+kind, func() any {
		one, two := stream.DeleteMsg(ctx, 5), stream.SecureDeleteMsg(ctx, 5)
		detailed := state(stream, jetstream.WithDeletedDetails(true))
		must(0, stream.Purge(ctx, jetstream.WithPurgeSubject("go.3")))
		must(0, stream.Purge(ctx, jetstream.WithPurgeKeep(3)))
		return fmt.Sprint(one, two, detailed, state(stream, jetstream.WithSubjectFilter(">")))
	})
	check("duplicates and expectations in "+kind, func() any {
		var result []any
		for _, option := range []jetstream.PublishOpt{
			jetstream.WithMsgID("1"), jetstream.WithMsgID("1"), jetstream.WithExpectLastMsgID("1"),
			jetstream.WithExpectLastMsgID("2"), jetstream.WithExpectStream("X"), jetstream.WithExpectLastSequence(1),
			jetstream.WithExpectLastSequencePerSubject(1), jetstream.WithExpectLastSequence(10002),
		} {
			ack, err := js.Publish(ctx, "go.x", nil, option)
			if err != nil {
				result = append(result, err)
			} else {
				result = append(result, ack.Sequence, ack.Duplicate)
			}
		}
		return result
	})
	check("update a stream in "+kind, func() any {
		config.MaxMsgs, config.Subjects = 2, []string{"go.*", "extra"}
		i := must(js.UpdateStream(ctx, config)).CachedInfo()
		_, err := js.UpdateStream(ctx, jetstream.StreamConfig{Name: "GO", Storage: other})
		return fmt.Sprint(i.Config.Subjects, i.State.Msgs, " ", err)
	})
	check("errors of streams in "+kind, func() any {
		_, exists := js.CreateStream(ctx, jetstream.StreamConfig{Name: "GO", Storage: storage})
		_, overlaps := js.CreateStream(ctx, jetstream.StreamConfig{Name: "G2", Storage: storage, Subjects: []string{"go.1"}})
		_, invalid := js.CreateStream(ctx, jetstream.StreamConfig{Name: "G2", Storage: storage, MaxAge: 5})
		_, missing := js.Stream(ctx, "NONE")
		_, nobody := js.Publish(ctx, "nobody.stores.this", nil)
		_, consumer := stream.Consumer(ctx, "none")
		return fmt.Sprint(exists, "; ", overlaps, "; ", invalid, "; ", missing, "; ", nobody, "; ", consumer)
	})
	check("full stream in "+kind, func() any {
		must(js.CreateStream(ctx, jetstream.StreamConfig{Name: "FULL", Storage: storage, MaxBytes: 50,
			Discard: jetstream.DiscardNew}))
		_, one := js.Publish(ctx, "FULL", make([]byte, 30))
		_, two := js.Publish(ctx, "FULL", make([]byte, 30))
		return fmt.Sprint(one, " ", two)
	})
	check("messages get too old in "+kind, func() any {
		s := must(js.CreateStream(ctx, jetstream.StreamConfig{Name: "OLD", Storage: storage,
			MaxAge: 200 * time.Millisecond}))
		must(js.Publish(ctx, "OLD", nil))
		before := state(s)
		for range 100 {
			if strings.HasPrefix(state(s), "0") {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		return before + ", then " + state(s)
	})
	check("list and delete streams in "+kind, func() any {
		var names []string
		for name := range js.StreamNames(ctx).Name() {
			names = append(names, name)
		}
		listed := 0
		for range js.ListStreams(ctx).Info() {
			listed++
		}
		account := must(js.AccountInfo(ctx))
		found := must(js.StreamNameBySubject(ctx, "extra"))
		for _, name := range names {
			must(0, js.DeleteStream(ctx, name))
		}
		return fmt.Sprint(names, listed, account.Streams, account.Memory, account.Store, account.Limits.MaxStreams, found,
			js.DeleteStream(ctx, "GO"), must(js.AccountInfo(ctx)).Memory)
	})
	check("read directly from streams in "+kind, func() any {
		s := must(js.CreateStream(ctx, jetstream.StreamConfig{Name: "DIRECT", Storage: storage, AllowDirect: true,
			Subjects:         []string{"d.*"},
			SubjectTransform: &jetstream.SubjectTransformConfig{Source: "d.*", Destination: "direct.{{wildcard(1)}}"},
			RePublish:        &jetstream.RePublish{Source: "direct.*", Destination: "copy.{{wildcard(1)}}"}}))
		sub := must(c.SubscribeSync("copy.*"))
		var result []any
		for i := range 5 {
			must(js.Publish(ctx, fmt.Sprintf("d.%d", i%2), fmt.Append(nil, i), jetstream.WithMsgID(fmt.Sprint(i))))
			copied := must(sub.NextMsg(wait))
			result = append(result, copied.Subject, string(copied.Data), copied.Header.Get("Nats-Subject"),
				copied.Header.Get("Nats-Sequence"), copied.Header.Get("Nats-Last-Sequence"), copied.Header.Get("Nats-Msg-Id"))
		}
		first := must(s.GetMsg(ctx, 1))
		last := must(s.GetLastMsgForSubject(ctx, "direct.0"))
		next := must(s.GetMsg(ctx, 2, jetstream.WithGetMsgSubject("direct.0")))
		_, missing := s.GetMsg(ctx, 99)
		return fmt.Sprintf("%v %s %s %d %s %d %v", result, first.Subject, first.Data, last.Sequence, last.Header.Get("Nats-Msg-Id"),
			next.Sequence, missing)
	})
	check("back up and restore a stream in "+kind, func() any {
		return backupAndRestore(c, js, state, storage)
	})
	check("events of streams in "+kind, func() any {
		sub := must(c.SubscribeSync("$JS.EVENT.ADVISORY.STREAM.>"))
		c.Flush()
		must(js.CreateStream(ctx, jetstream.StreamConfig{Name: "EVENT", Storage: storage}))
		must(0, js.DeleteStream(ctx, "EVENT"))
		return fmt.Sprint(must(sub.NextMsg(wait)).Subject, " ", must(sub.NextMsg(wait)).Subject)
	})
}

// Key-Value buckets and object stores are streams with special settings.
func buckets(storage jetstream.StorageType) {
	kind := storage.String()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c := connect("JETSTREAM")
	defer c.Close()
	js := must(jetstream.New(c))
	show := func(e jetstream.KeyValueEntry) string {
		return fmt.Sprintf("%s %s %d %d %v", e.Key(), e.Value(), e.Revision(), e.Delta(), e.Operation())
	}

	check("key-value bucket in "+kind, func() any {
		kv := must(js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "GO", Storage: storage, History: 3}))
		watcher := must(kv.WatchAll(ctx))
		var result []any
		note := func(values ...any) { result = append(result, append(values, ";")...) }
		for i := range 5 {
			note(must(kv.Put(ctx, "a", fmt.Append(nil, i))))
		}
		note(must(kv.Create(ctx, "b.c", []byte("new"))))
		_, exists := kv.Create(ctx, "a", nil)
		_, conflict := kv.Update(ctx, "a", nil, 1)
		note(exists, conflict, must(kv.Update(ctx, "a", []byte("updated"), 5)))
		note(show(must(kv.Get(ctx, "a"))), show(must(kv.GetRevision(ctx, "a", 5))))
		_, old := kv.GetRevision(ctx, "a", 1)
		_, missing := kv.Get(ctx, "x")
		note(old, missing)
		for _, e := range must(kv.History(ctx, "a")) {
			note(show(e))
		}
		must(0, kv.Delete(ctx, "b.c"))
		_, deleted := kv.Get(ctx, "b.c")
		note(deleted, must(kv.Create(ctx, "b.c", []byte("again"))))
		note(kv.Purge(ctx, "a", jetstream.LastRevision(3)))
		must(0, kv.Purge(ctx, "a"))
		for _, e := range must(kv.History(ctx, "a")) {
			note(show(e))
		}
		note(must(kv.Keys(ctx)))
		for range 11 {
			if e := <-watcher.Updates(); e != nil {
				note(show(e))
			}
		}
		must(0, kv.PurgeDeletes(ctx, jetstream.DeleteMarkersOlderThan(-1)))
		status := must(kv.Status(ctx))
		note(status.Values(), status.History(), status.TTL(), status.Bytes())
		for name := range js.KeyValueStoreNames(ctx).Name() {
			note(name)
		}
		note(js.DeleteKeyValue(ctx, "GO"), js.DeleteKeyValue(ctx, "GO"))
		return result
	})
	check("keys with a time to live in "+kind, func() any {
		kv := must(js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "TTL", Storage: storage, LimitMarkerTTL: time.Second}))
		config := must(js.Stream(ctx, "KV_TTL")).CachedInfo().Config
		watcher := must(kv.WatchAll(ctx, jetstream.UpdatesOnly()))
		must(kv.Put(ctx, "stays", nil))
		must(kv.Create(ctx, "goes", []byte("x"), jetstream.KeyTTL(time.Second)))
		must(kv.Put(ctx, "purged", nil))
		must(0, kv.Purge(ctx, "purged", jetstream.PurgeTTL(time.Second)))
		result := []any{config.AllowMsgTTL, config.SubjectDeleteMarkerTTL, config.AllowRollup, config.DenyDelete}
		for range 5 {
			result = append(result, show(<-watcher.Updates()), ";")
		}
		_, err := kv.Get(ctx, "goes")
		stream := must(js.Stream(ctx, "KV_TTL"))
		marker := must(stream.GetLastMsgForSubject(ctx, "$KV.TTL.goes"))
		marker.Header.Del("Nats-Time-Stamp")
		for must(stream.Info(ctx)).State.Msgs > 1 {
			time.Sleep(20 * time.Millisecond)
		}
		result = append(result, err, marker.Header, marker.Data, stream.CachedInfo().State.LastSeq, must(kv.Keys(ctx)))
		must(0, js.DeleteKeyValue(ctx, "TTL"))
		return result
	})
	check("mirrors and sources in "+kind, func() any {
		must(js.CreateStream(ctx, jetstream.StreamConfig{Name: "ORIGIN", Subjects: []string{"origin.>"}, Storage: storage}))
		for i := range 20 {
			must(js.Publish(ctx, fmt.Sprintf("origin.%d.%d", i%2, i), fmt.Append(nil, i), jetstream.WithMsgID(fmt.Sprint(i))))
		}
		// Waits until the stream has as many messages.
		show := func(s jetstream.Stream, count uint64) []any {
			for must(s.Info(ctx)).State.Msgs < count {
				time.Sleep(10 * time.Millisecond)
			}
			info := s.CachedInfo()
			result := []any{info.State.FirstSeq, info.State.LastSeq, info.Config.MirrorDirect, ";"}
			for i := info.State.FirstSeq; i <= info.State.LastSeq; i++ {
				m, err := s.GetMsg(ctx, i)
				if err != nil {
					result = append(result, err, ";")
					continue
				}
				// The last part is different for each stream.
				mark := strings.Fields(m.Header.Get("Nats-Stream-Source"))
				if len(mark) > 0 {
					mark = mark[:5]
				}
				result = append(result, m.Subject, string(m.Data), m.Header.Get("Nats-Msg-Id"), mark, ";")
			}
			return result
		}
		mirror := must(js.CreateStream(ctx, jetstream.StreamConfig{Name: "MIRROR", Storage: storage,
			Mirror: &jetstream.StreamSource{Name: "ORIGIN", OptStartSeq: 5, FilterSubject: "origin.0.*"}}))
		result := show(mirror, 8)
		sources := []*jetstream.StreamSource{{Name: "ORIGIN",
			SubjectTransforms: []jetstream.SubjectTransformConfig{{Source: "origin.1.*", Destination: "one.{{wildcard(1)}}"}}}, {Name: "OTHER"}}
		must(js.CreateStream(ctx, jetstream.StreamConfig{Name: "OTHER", Subjects: []string{"other.*"}, Storage: storage}))
		for range 8 {
			must(js.Publish(ctx, "other.x", nil))
		}
		config := jetstream.StreamConfig{Name: "ALL", Subjects: []string{"own"}, Storage: storage, Sources: sources[:1]}
		all := must(js.CreateStream(ctx, config))
		result = append(result, show(all, 10)...)
		config.Sources = sources
		must(js.UpdateStream(ctx, config))
		result = append(result, show(all, 18)...)
		must(js.Publish(ctx, "own", nil))
		must(js.Publish(ctx, "origin.1.x", nil))
		result = append(result, show(all, 20)[:3]...)
		// Consumers work like with any other stream.
		consumer := must(all.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{FilterSubjects: []string{"one.>"}}))
		for m := range must(consumer.Fetch(10)).Messages() {
			result = append(result, m.Subject())
		}
		for _, name := range []string{"ALL", "MIRROR", "ORIGIN", "OTHER"} {
			must(0, js.DeleteStream(ctx, name))
		}
		return result
	})
	// This client has only the settings, so the rest are plain requests.
	check("batches and counters in "+kind, func() any {
		stream := must(js.CreateStream(ctx, jetstream.StreamConfig{Name: "BATCHES", Subjects: []string{"batches.*"},
			Storage: storage, AllowAtomicPublish: true}))
		counters := must(js.CreateStream(ctx, jetstream.StreamConfig{Name: "COUNTERS", Subjects: []string{"counters.*"},
			Storage: storage, AllowMsgCounter: true}))
		result := []any{stream.CachedInfo().Config.AllowAtomicPublish, counters.CachedInfo().Config.AllowMsgCounter}
		send := func(subject string, data string, headers ...string) {
			m := nats.NewMsg(subject)
			m.Data = []byte(data)
			for i := 0; i < len(headers); i += 2 {
				m.Header.Set(headers[i], headers[i+1])
			}
			answer := must(js.Conn().RequestMsg(m, 5*time.Second)).Data
			var fields map[string]any
			if len(answer) > 0 {
				must(0, json.Unmarshal(answer, &fields))
			}
			result = append(result, fields, ";")
		}
		id, sequence, commit := "Nats-Batch-Id", "Nats-Batch-Sequence", "Nats-Batch-Commit"
		send("batches.a", "1", id, "x", sequence, "1")
		send("batches.b", "2", id, "x", sequence, "2")
		send("batches.c", "", id, "x", sequence, "3", commit, "eob")
		send("batches.a", "3", id, "y", sequence, "1")
		send("batches.a", "4", id, "y", sequence, "3", commit, "1")
		send("batches.a", "5", id, "z", sequence, "1", commit, "1", "Nats-Expected-Last-Sequence", "9")
		consumer := must(stream.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{}))
		for m := range must(consumer.Fetch(2)).Messages() {
			result = append(result, m.Subject(), string(m.Data()), must(m.Metadata()).NumPending)
		}
		for _, increment := range []string{"+1", "99999999999999999999", "-5", "1.5"} {
			send("counters.a", "", "Nats-Incr", increment)
		}
		send("counters.a", "1")
		must(0, js.DeleteStream(ctx, "BATCHES"))
		must(0, js.DeleteStream(ctx, "COUNTERS"))
		return result
	})
	check("schedules in "+kind, func() any {
		config := jetstream.StreamConfig{Name: "SCHEDULES", Subjects: []string{"schedules.*"}, Storage: storage,
			AllowMsgSchedules: true, AllowBatchPublish: true, AllowMsgTTL: true}
		if storage == jetstream.FileStorage {
			config.PersistMode = jetstream.AsyncPersistMode
		}
		stream := must(js.CreateStream(ctx, config))
		used := stream.CachedInfo().Config
		result := []any{used.AllowMsgSchedules, used.AllowBatchPublish, used.AllowRollup, used.PersistMode}
		target := jetstream.WithScheduleTarget("schedules.target")
		publish := func(subject string, options ...jetstream.PublishOpt) {
			_, err := js.Publish(ctx, "schedules."+subject, []byte(subject), options...)
			result = append(result, fmt.Sprint(err))
		}
		publish("source")
		publish("once", jetstream.WithScheduleAt(time.Now().Add(time.Second)), target, jetstream.WithScheduleTTL(time.Hour))
		publish("cron", jetstream.WithScheduleCron("* * * * * *"), jetstream.WithScheduleTarget("schedules.cron-target"),
			jetstream.WithScheduleSource("schedules.source"), jetstream.WithScheduleTimeZone("Asia/Tokyo"))
		publish("wrong", jetstream.WithScheduleCron("x"), target)
		publish("wrong", jetstream.WithScheduleEvery(time.Hour), jetstream.WithScheduleTarget("other"))
		publish("wrong", jetstream.WithScheduleCron("@daily"), target, jetstream.WithScheduleTimeZone("x"))
		publish("wrong", jetstream.WithScheduleEvery(time.Hour), target, jetstream.WithScheduleSource("other"))
		for _, subject := range []string{"target", "cron-target"} {
			consumer := must(stream.CreateConsumer(ctx, jetstream.ConsumerConfig{FilterSubject: "schedules." + subject,
				AckPolicy: jetstream.AckNonePolicy}))
			m := must(consumer.Next(jetstream.FetchMaxWait(5 * time.Second)))
			next := m.Headers().Get("Nats-Schedule-Next")
			result = append(result, string(m.Data()), m.Headers().Get("Nats-Scheduler"), m.Headers().Get("Nats-TTL"),
				next == "purge", strings.HasSuffix(next, "+09:00"))
		}
		_, err := stream.GetLastMsgForSubject(ctx, "schedules.once")
		result = append(result, fmt.Sprint(err))
		must(0, js.DeleteStream(ctx, "SCHEDULES"))
		return result
	})
	check("mirrored buckets in "+kind, func() any {
		origin := must(js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "ORIGIN", Storage: storage, History: 2}))
		must(origin.Put(ctx, "a", []byte("1")))
		mirror := must(js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "MIRROR", Storage: storage, History: 2,
			Mirror: &jetstream.StreamSource{Name: "ORIGIN"}}))
		all := must(js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "ALL", Storage: storage,
			Sources: []*jetstream.StreamSource{{Name: "ORIGIN"}}}))
		var result []any
		for _, kv := range []jetstream.KeyValue{mirror, all} {
			// Writes go to the origin, except for the bucket with sources.
			must(mirror.Put(ctx, "a", []byte("2")))
			must(0, origin.Delete(ctx, "a"))
			must(origin.Create(ctx, "b", []byte(kv.Bucket())))
			// This client looks for the keys of a mirror with the wrong name.
			prefix := "$KV." + kv.Bucket() + "."
			if kv == mirror {
				prefix = "$KV.ORIGIN."
			}
			stream := must(js.Stream(ctx, "KV_"+kv.Bucket()))
			for ctx.Err() == nil {
				m, err := stream.GetLastMsgForSubject(ctx, prefix+"b")
				if err == nil && string(m.Data) == kv.Bucket() {
					// A bucket with sources can miss what the history removes before.
					result = append(result, m.Subject, kv != mirror || m.Sequence == 4)
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
			deleted := must(stream.GetLastMsgForSubject(ctx, prefix+"a"))
			result = append(result, deleted.Header.Get("KV-Operation"), ";")
			must(0, origin.Purge(ctx, "b"))
		}
		must(all.Create(ctx, "c", []byte("3")))
		entry := must(all.Get(ctx, "c"))
		_, deleted := all.Get(ctx, "a")
		result = append(result, entry.Key(), string(entry.Value()), deleted)
		must(all.Put(ctx, "own", nil))
		_, err := origin.Get(ctx, "own")
		result = append(result, err)
		for _, name := range []string{"ALL", "MIRROR", "ORIGIN"} {
			must(0, js.DeleteKeyValue(ctx, name))
		}
		return result
	})
	check("object store in "+kind, func() any {
		store := must(js.CreateObjectStore(ctx, jetstream.ObjectStoreConfig{Bucket: "GO", Storage: storage}))
		large := bytes.Repeat([]byte("0123456789abcdef"), 50000)
		info := must(store.PutBytes(ctx, "large", large))
		result := []any{info.Size, info.Chunks, info.Digest, bytes.Equal(must(store.GetBytes(ctx, "large")), large), ";"}
		must(store.PutString(ctx, "text", "one"))
		must(store.PutString(ctx, "text", "two"))
		must(store.AddLink(ctx, "link", must(store.GetInfo(ctx, "text"))))
		result = append(result, must(store.GetString(ctx, "text")), must(store.GetString(ctx, "link")), ";")
		must(0, store.UpdateMeta(ctx, "text", jetstream.ObjectMeta{Name: "renamed", Description: "d"}))
		must(0, store.Delete(ctx, "large"))
		_, deleted := store.GetInfo(ctx, "large")
		for _, o := range must(store.List(ctx)) {
			result = append(result, o.Name, o.Description, o.Size, ";")
		}
		state := must(js.Stream(ctx, "OBJ_GO")).CachedInfo().State
		result = append(result, deleted, state.Msgs, state.LastSeq, state.NumSubjects)
		must(0, store.Seal(ctx))
		_, sealed := store.PutString(ctx, "text", "three")
		config := must(js.Stream(ctx, "OBJ_GO")).CachedInfo().Config
		result = append(result, sealed, config.Sealed, config.AllowRollup, config.DenyPurge)
		must(0, js.DeleteObjectStore(ctx, "GO"))
		return result
	})
}

// The Go client has no functions for this, but the tools of NATS do the same.
// Prints subject, data, and how often a message was delivered as which one.
func describe(m jetstream.Msg) string {
	i := must(m.Metadata())
	return fmt.Sprintf("%s=%s:%d.%d.%d+%d", m.Subject(), m.Data(), i.NumDelivered, i.Sequence.Stream, i.Sequence.Consumer, i.NumPending)
}

func describeAll(batch jetstream.MessageBatch, err error) string {
	var result []string
	for m := range must(batch, err).Messages() {
		result = append(result, describe(m))
		m.Ack()
	}
	return fmt.Sprint(result, " ", batch.Error())
}

func consumers() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c := connect("JETSTREAM")
	defer c.Close()
	js := must(jetstream.New(c))
	stream := must(js.CreateStream(ctx, jetstream.StreamConfig{Name: "WORK", Subjects: []string{"work.>"}, Storage: jetstream.MemoryStorage}))
	for i := range 20 {
		must(js.Publish(ctx, fmt.Sprintf("work.%d", i%4), fmt.Append(nil, i)))
	}
	state := func(consumer jetstream.Consumer) string {
		must(0, c.Flush())
		i := must(consumer.Info(ctx))
		return fmt.Sprint(i.Delivered.Consumer, i.Delivered.Stream, i.AckFloor.Consumer, i.AckFloor.Stream,
			i.NumAckPending, i.NumRedelivered, i.NumPending, i.NumWaiting)
	}
	config := jetstream.ConsumerConfig{Durable: "worker", AckPolicy: jetstream.AckExplicitPolicy, Description: "text",
		FilterSubjects: []string{"work.0", "work.1"}, MaxDeliver: 3, MaxRequestBatch: 50, Metadata: map[string]string{"a": "b"}}

	var worker jetstream.Consumer
	check("create a consumer", func() any {
		worker = must(stream.CreateConsumer(ctx, config))
		i := worker.CachedInfo()
		delete(i.Config.Metadata, "_nats.ver")
		delete(i.Config.Metadata, "_nats.level")
		return fmt.Sprintf("%+v %d", i.Config, i.NumPending)
	})
	check("fetch messages", func() any {
		one := describeAll(worker.Fetch(3))
		two := describeAll(worker.FetchNoWait(50))
		three := describeAll(worker.Fetch(1, jetstream.FetchMaxWait(50*time.Millisecond)))
		_, err := worker.Next(jetstream.FetchMaxWait(50 * time.Millisecond))
		return fmt.Sprint(one, two, three, err, state(worker))
	})
	check("limits of requests", func() any {
		return describeAll(worker.Fetch(51)) + describeAll(worker.FetchBytes(10, jetstream.FetchMaxWait(50*time.Millisecond)))
	})
	check("ways to confirm", func() any {
		for i := range 5 {
			must(js.Publish(ctx, "work.0", fmt.Append(nil, "more", i)))
		}
		var result []any
		// nats-server can handle a request before the confirmation that came first.
		next := func() jetstream.Msg {
			time.Sleep(20 * time.Millisecond)
			m := must(worker.Next(jetstream.FetchMaxWait(wait)))
			result = append(result, describe(m))
			return m
		}
		must(0, next().DoubleAck(ctx))
		must(0, next().Nak())
		must(0, next().InProgress())
		must(0, next().Term())
		must(0, next().TermWithReason("no use"))
		must(0, next().NakWithDelay(200*time.Millisecond))
		time.Sleep(20 * time.Millisecond)
		result = append(result, state(worker))
		must(0, next().DoubleAck(ctx))
		return append(result, state(worker))
	})
	check("consume messages in the background", func() any {
		all := must(stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{Name: "all", AckPolicy: jetstream.AckAllPolicy, MaxAckPending: -1}))
		done := make(chan string, 1)
		count := 0
		consuming := must(all.Consume(func(m jetstream.Msg) {
			if count++; count == 1025 {
				must(0, m.DoubleAck(ctx))
				done <- describe(m)
			}
		}, jetstream.PullMaxMessages(100)))
		defer consuming.Stop()
		for range 1000 {
			must(js.PublishAsync("work.3", nil))
		}
		return <-done + " " + fmt.Sprint(must(all.Info(ctx)).AckFloor.Stream)
	})
	check("iterate over messages", func() any {
		rest := must(stream.CreateConsumer(ctx, jetstream.ConsumerConfig{DeliverPolicy: jetstream.DeliverByStartSequencePolicy, OptStartSeq: 1000}))
		messages := must(rest.Messages(jetstream.PullMaxMessages(7), jetstream.PullHeartbeat(500*time.Millisecond), jetstream.PullExpiry(time.Second)))
		defer messages.Stop()
		var last jetstream.Msg
		for range 26 {
			last = must(messages.Next())
		}
		return describe(last)
	})
	check("ordered consumer", func() any {
		ordered := must(stream.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{FilterSubjects: []string{"work.2"}, HeadersOnly: true}))
		var result []string
		for range 2 {
			for m := range must(ordered.Fetch(2)).Messages() {
				result = append(result, describe(m), m.Headers().Get("Nats-Msg-Size"))
			}
		}
		return result
	})
	check("starting points", func() any {
		var result []string
		for _, policy := range []jetstream.DeliverPolicy{jetstream.DeliverLastPolicy, jetstream.DeliverLastPerSubjectPolicy, jetstream.DeliverNewPolicy} {
			started := must(stream.CreateConsumer(ctx, jetstream.ConsumerConfig{DeliverPolicy: policy, FilterSubjects: []string{"work.*"}}))
			result = append(result, describeAll(started.FetchNoWait(10)))
		}
		return result
	})
	check("events of consumers", func() any {
		events := must(c.SubscribeSync("$JS.EVENT.ADVISORY.CONSUMER.*.WORK.events"))
		config := jetstream.ConsumerConfig{Name: "events", AckPolicy: jetstream.AckExplicitPolicy, MaxDeliver: 1, AckWait: 50 * time.Millisecond}
		must(must(stream.CreateConsumer(ctx, config)).Next())
		must(events.NextMsg(wait))
		given := must(events.NextMsg(wait))
		must(0, stream.DeleteConsumer(ctx, "events"))
		return fmt.Sprint(given.Subject, " ", must(events.NextMsg(wait)).Subject)
	})
	check("consumer that is deleted", func() any {
		gone := must(stream.CreateConsumer(ctx, jetstream.ConsumerConfig{Name: "gone", DeliverPolicy: jetstream.DeliverNewPolicy}))
		batch := must(gone.Fetch(5))
		time.Sleep(20 * time.Millisecond)
		must(0, stream.DeleteConsumer(ctx, "gone"))
		for range batch.Messages() {
		}
		_, err := gone.Next(jetstream.FetchMaxWait(100 * time.Millisecond))
		return fmt.Sprint(batch.Error(), ", ", err)
	})
	check("update and list consumers", func() any {
		config.MaxDeliver, config.FilterSubjects = 5, []string{"work.>"}
		updated := must(stream.UpdateConsumer(ctx, config))
		result := []any{updated.CachedInfo().Config.MaxDeliver, updated.CachedInfo().NumPending}
		config.Durable, config.Name = "small", "small"
		must(stream.CreateConsumer(ctx, config))
		names := map[string]bool{}
		for name := range stream.ConsumerNames(ctx).Name() {
			names[name] = true
		}
		listed := 0
		for i := range stream.ListConsumers(ctx).Info() {
			if names[i.Name] {
				listed++
			}
		}
		return append(result, len(names) == listed, names["worker"], names["small"], must(js.AccountInfo(ctx)).Consumers == listed)
	})
	check("errors of consumers", func() any {
		var result []any
		_, err := stream.Consumer(ctx, "nobody")
		result = append(result, err, stream.DeleteConsumer(ctx, "nobody"))
		_, err = stream.UpdateConsumer(ctx, jetstream.ConsumerConfig{Name: "nobody"})
		result = append(result, err)
		_, err = js.CreateConsumer(ctx, "NOWHERE", jetstream.ConsumerConfig{})
		result = append(result, err)
		for _, wrong := range []jetstream.ConsumerConfig{
			{Name: "worker"},
			{Durable: "worker", AckPolicy: jetstream.AckAllPolicy},
			{FilterSubjects: []string{"a.*", "a.b"}},
			{FilterSubjects: []string{"a", "b"}, FilterSubject: "a"},
			{BackOff: []time.Duration{1, 2}, MaxDeliver: 1},
			{OptStartSeq: 5},
			{MaxRequestExpires: 5},
		} {
			_, err := stream.CreateConsumer(ctx, wrong)
			result = append(result, err)
		}
		return result
	})
	check("consumers with the older API", func() any {
		old := must(c.JetStream())
		sub := must(old.PullSubscribe("work.1", "old", nats.AckWait(50*time.Millisecond)))
		var result []any
		for range 2 {
			for _, m := range must(sub.Fetch(2)) {
				i := must(m.Metadata())
				result = append(result, string(m.Data), i.NumDelivered, i.Sequence.Consumer, i.NumPending)
			}
			time.Sleep(100 * time.Millisecond)
		}
		_, err := sub.Fetch(10, nats.MaxWait(50*time.Millisecond), nats.PullMaxBytes(1))
		return append(result, err, sub.Unsubscribe())
	})
	pushConsumers(ctx, c, js, stream)
	newerConsumers(ctx, c, js, stream)
	streamsOfOthers(ctx)
	must(0, js.DeleteStream(ctx, "WORK"))

	for _, storage := range []jetstream.StorageType{jetstream.MemoryStorage, jetstream.FileStorage} {
		left := func(s jetstream.Stream) string {
			state := must(s.Info(ctx)).State
			return fmt.Sprint(state.Msgs, " from ", state.FirstSeq, " to ", state.LastSeq)
		}
		check("work queue in "+storage.String(), func() any {
			s := must(js.CreateStream(ctx, jetstream.StreamConfig{Name: "QUEUE", Subjects: []string{"queue.*"}, Storage: storage,
				Retention: jetstream.WorkQueuePolicy}))
			for i := range 6 {
				must(js.Publish(ctx, fmt.Sprintf("queue.%d", i%2), fmt.Append(nil, i)))
			}
			config := jetstream.ConsumerConfig{Durable: "zero", AckPolicy: jetstream.AckExplicitPolicy, FilterSubject: "queue.0"}
			zero := must(s.CreateConsumer(ctx, config))
			var result []any
			for _, wrong := range []jetstream.ConsumerConfig{
				{Name: "x", AckPolicy: jetstream.AckExplicitPolicy},
				{Name: "x", AckPolicy: jetstream.AckExplicitPolicy, FilterSubject: "queue.*"},
				{Name: "x", AckPolicy: jetstream.AckNonePolicy, FilterSubject: "queue.1"},
				{Name: "x", AckPolicy: jetstream.AckAllPolicy, FilterSubject: "queue.1"},
				{Name: "x", AckPolicy: jetstream.AckExplicitPolicy, FilterSubject: "queue.1", DeliverPolicy: jetstream.DeliverNewPolicy},
			} {
				_, err := s.CreateConsumer(ctx, wrong)
				result = append(result, err)
			}
			m := must(zero.Next())
			result = append(result, describe(m), left(s), m.DoubleAck(ctx), left(s))
			must(0, must(zero.Next()).Term())
			must(0, must(zero.Next()).DoubleAck(ctx))
			must(0, s.DeleteConsumer(ctx, "zero"))
			rest := must(s.CreateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy}))
			result = append(result, left(s), describeAll(rest.Fetch(3)))
			_, err := js.UpdateStream(ctx, jetstream.StreamConfig{Name: "QUEUE", Subjects: []string{"queue.*"}, Storage: storage})
			return append(result, err, js.DeleteStream(ctx, "QUEUE"))
		})
		check("interest in "+storage.String(), func() any {
			s := must(js.CreateStream(ctx, jetstream.StreamConfig{Name: "INTEREST", Subjects: []string{"interest.*"}, Storage: storage,
				Retention: jetstream.InterestPolicy}))
			result := []any{must(js.Publish(ctx, "interest.0", nil)).Sequence, left(s)}
			one := must(s.CreateConsumer(ctx, jetstream.ConsumerConfig{Durable: "one", AckPolicy: jetstream.AckExplicitPolicy}))
			two := must(s.CreateConsumer(ctx, jetstream.ConsumerConfig{Durable: "two", AckPolicy: jetstream.AckAllPolicy, FilterSubject: "interest.1"}))
			for i := range 4 {
				must(js.Publish(ctx, fmt.Sprintf("interest.%d", i%2), fmt.Append(nil, i)))
			}
			for range 3 {
				must(0, must(one.Next()).DoubleAck(ctx))
				result = append(result, left(s))
			}
			must(two.Next())
			must(0, must(two.Next()).DoubleAck(ctx))
			result = append(result, left(s))
			must(0, s.DeleteConsumer(ctx, "one"))
			return append(result, left(s), js.DeleteStream(ctx, "INTEREST"))
		})
	}
}

func pushConsumers(ctx context.Context, c *nats.Conn, js jetstream.JetStream, stream jetstream.Stream) {
	old := must(c.JetStream())
	info := func(m *nats.Msg) string {
		i := must(m.Metadata())
		return fmt.Sprintf("%s=%s:%d.%d.%d+%d", m.Subject, m.Data, i.NumDelivered, i.Sequence.Stream, i.Sequence.Consumer, i.NumPending)
	}
	next := func(sub *nats.Subscription) string { return info(must(sub.NextMsg(wait))) }

	check("push consumer", func() any {
		sub := must(old.SubscribeSync("work.0", nats.Durable("pushed"), nats.AckWait(time.Second), nats.MaxDeliver(3), nats.StartSequence(1), nats.ManualAck()))
		first := must(sub.NextMsg(wait))
		result := []any{info(first), next(sub), first.AckSync()}
		i := must(sub.ConsumerInfo())
		result = append(result, i.PushBound, i.Config.DeliverSubject != "", i.Config.AckWait, i.Config.MaxAckPending)
		// Somebody uses it already.
		_, err := old.SubscribeSync("work.0", nats.Durable("pushed"))
		return append(result, err, sub.Unsubscribe())
	})
	check("push consumer for a group", func() any {
		first := must(old.QueueSubscribeSync("work.1", "group", nats.Durable("shared"), nats.AckExplicit()))
		second := must(old.QueueSubscribeSync("work.1", "group", nats.Durable("shared"), nats.AckExplicit()))
		messages := map[uint64]bool{}
		for range 5 {
			m, err := first.NextMsg(20 * time.Millisecond)
			if err != nil {
				m = must(second.NextMsg(wait))
			}
			must(0, m.AckSync())
			messages[must(m.Metadata()).Sequence.Stream] = true
		}
		i := must(first.ConsumerInfo())
		_, other := old.QueueSubscribeSync("work.1", "others", nats.Durable("shared"))
		_, alone := old.SubscribeSync("work.1", nats.Durable("shared"))
		return fmt.Sprint(messages, i.Config.DeliverGroup, i.PushBound, i.NumAckPending, " ", other, " ", alone)
	})
	check("ordered push consumer", func() any {
		big := must(js.CreateStream(ctx, jetstream.StreamConfig{Name: "BIG", Subjects: []string{"big"}, Storage: jetstream.MemoryStorage}))
		for range 500 {
			must(js.PublishAsync("big", make([]byte, 50000)))
		}
		<-js.PublishAsyncComplete()
		done := make(chan string, 1)
		count, size := 0, 0
		sub := must(old.Subscribe("big", func(m *nats.Msg) {
			count++
			size += len(m.Data)
			if i := must(m.Metadata()); int(i.Sequence.Stream) != count || count == 500 {
				done <- fmt.Sprint(count, size, i.Sequence, i.NumPending)
			}
		}, nats.OrderedConsumer()))
		result := <-done
		i := must(sub.ConsumerInfo())
		return fmt.Sprint(result, i.Config.FlowControl, i.Config.Heartbeat, i.Config.AckPolicy, sub.Unsubscribe(), big.CachedInfo().Config.Name, js.DeleteStream(ctx, "BIG"))
	})
	check("push consumer with heartbeats", func() any {
		sub := must(c.SubscribeSync("beats"))
		must(old.AddConsumer("WORK", &nats.ConsumerConfig{Name: "beats", DeliverSubject: "beats", Heartbeat: 100 * time.Millisecond,
			DeliverPolicy: nats.DeliverLastPolicy, FilterSubject: "work.2", HeadersOnly: true, RateLimit: 8000000}))
		m := must(sub.NextMsg(wait))
		beat := must(sub.NextMsg(wait))
		must(0, old.DeleteConsumer("WORK", "beats"))
		return fmt.Sprint(m.Subject, m.Header, len(m.Data), beat.Header, sub.Unsubscribe())
	})
	check("push consumers with the newer API", func() any {
		created := must(stream.CreatePushConsumer(ctx, jetstream.ConsumerConfig{Durable: "new", DeliverSubject: "new.inbox", FilterSubject: "work.0",
			AckPolicy: jetstream.AckExplicitPolicy, IdleHeartbeat: time.Second, FlowControl: true}))
		found := make(chan string, 100)
		consuming := must(created.Consume(func(m jetstream.Msg) {
			must(0, m.DoubleAck(ctx))
			found <- describe(m)
		}))
		result := []any{<-found, <-found}
		consuming.Stop()
		_, err := stream.Consumer(ctx, "new")
		return append(result, err)
	})
	check("errors of push consumers", func() any {
		var result []any
		for _, wrong := range []nats.ConsumerConfig{
			{DeliverSubject: "a.*"},
			{DeliverSubject: "work.x"},
			{DeliverSubject: "$JS.API.x"},
			{DeliverSubject: "a", MaxWaiting: 5},
			{DeliverSubject: "a", Heartbeat: 5},
			{DeliverSubject: "a", FlowControl: true},
			{DeliverSubject: "a", MaxAckPending: 5, AckPolicy: nats.AckNonePolicy},
			{Heartbeat: time.Second},
			{FlowControl: true},
			{RateLimit: 5},
			{Durable: "shared", AckPolicy: nats.AckExplicitPolicy, FilterSubject: "work.1"},
		} {
			_, err := old.AddConsumer("WORK", &wrong)
			result = append(result, err)
		}
		return result
	})
	// What watchers of keys do.
	check("watch the last messages", func() any {
		sub := must(old.SubscribeSync("work.*", nats.OrderedConsumer(), nats.DeliverLastPerSubject(), nats.HeadersOnly()))
		var result []any
		for range 4 {
			m := must(sub.NextMsg(wait))
			result = append(result, info(m), m.Header)
		}
		must(js.Publish(ctx, "work.9", []byte("new")))
		return append(result, next(sub), sub.Unsubscribe())
	})

}

func newerConsumers(ctx context.Context, c *nats.Conn, js jetstream.JetStream, stream jetstream.Stream) {
	create := func(config jetstream.ConsumerConfig) jetstream.Consumer {
		config.AckPolicy = jetstream.AckExplicitPolicy
		return must(stream.CreateConsumer(ctx, config))
	}
	short := jetstream.FetchMaxWait(50 * time.Millisecond)

	check("pause a consumer", func() any {
		until := time.Date(2200, 1, 1, 0, 0, 0, 0, time.UTC)
		consumer := create(jetstream.ConsumerConfig{Durable: "paused", FilterSubject: "work.0", PauseUntil: &until})
		i := consumer.CachedInfo()
		result := []any{i.Paused, i.PauseRemaining > 0, i.Config.PauseUntil, describeAll(consumer.Fetch(1, short))}
		resumed := must(stream.ResumeConsumer(ctx, "paused"))
		result = append(result, resumed.Paused, resumed.PauseUntil, describeAll(consumer.Fetch(1)))
		again := must(js.PauseConsumer(ctx, "WORK", "paused", time.Now().Add(300*time.Millisecond)))
		// It goes on by itself.
		result = append(result, again.Paused, again.PauseRemaining > 0, describeAll(consumer.Fetch(1)))
		_, err := stream.PauseConsumer(ctx, "nobody", until)
		return append(result, err, must(consumer.Info(ctx)).Paused)
	})
	check("reset a consumer", func() any {
		consumer := create(jetstream.ConsumerConfig{Durable: "reset", FilterSubject: "work.0", DeliverPolicy: jetstream.DeliverByStartSequencePolicy, OptStartSeq: 5})
		result := []any{describeAll(consumer.Fetch(2)), c.Flush()}
		first := must(stream.ResetConsumer(ctx, "reset"))
		result = append(result, first.ResetSeq, first.Delivered, first.AckFloor, describeAll(consumer.Fetch(1)))
		second := must(js.ResetConsumerToSequence(ctx, "WORK", "reset", 6))
		result = append(result, second.ResetSeq, second.NumPending, describeAll(consumer.Fetch(1)))
		_, err := stream.ResetConsumerToSequence(ctx, "reset", 4)
		return append(result, err)
	})
	check("consumer with a pinned client", func() any {
		events := must(c.SubscribeSync("$JS.EVENT.ADVISORY.CONSUMER.*.WORK.pinned"))
		consumer := create(jetstream.ConsumerConfig{Durable: "pinned", FilterSubject: "work.0", PriorityPolicy: jetstream.PriorityPolicyPinned,
			PriorityGroups: []string{"g"}, PinnedTTL: 10 * time.Second})
		other := must(stream.Consumer(ctx, "pinned"))
		group := jetstream.FetchPriorityGroup("g")
		result := []any{describeAll(consumer.Fetch(1, group)), describeAll(other.Fetch(1, group, short)), describeAll(consumer.Fetch(1, group))}
		i := must(consumer.Info(ctx)).PriorityGroups[0]
		result = append(result, i.Group, i.PinnedClientID != "", time.Since(i.PinnedTS) < time.Minute, stream.UnpinConsumer(ctx, "pinned", "g"))
		result = append(result, describeAll(other.Fetch(1, group)), describeAll(consumer.Fetch(1, group, short)))
		for range 4 {
			result = append(result, must(events.NextMsg(wait)).Subject)
		}
		_, err := consumer.Fetch(1)
		return append(result, err, stream.UnpinConsumer(ctx, "pinned", "x"), stream.UnpinConsumer(ctx, "nobody", "g"))
	})
	check("consumer with overflow", func() any {
		consumer := create(jetstream.ConsumerConfig{Durable: "overflow", FilterSubject: "work.0", PriorityPolicy: jetstream.PriorityPolicyOverflow, PriorityGroups: []string{"g"}})
		group := jetstream.FetchPriorityGroup("g")
		fetch := func(options ...jetstream.FetchOpt) string {
			return describeAll(consumer.Fetch(1, append(options, group, short)...))
		}
		result := []any{describeAll(consumer.Fetch(2, group, jetstream.FetchMinPending(5))), fetch(jetstream.FetchMinPending(50))}
		// nats-server can handle a request before the confirmation that came first.
		must(0, c.Flush())
		time.Sleep(20 * time.Millisecond)
		result = append(result, fetch(jetstream.FetchMinAckPending(1)))
		open := must(consumer.Next(group))
		return append(result, describe(open), fetch(jetstream.FetchMinAckPending(1)))
	})
	check("consumer with priorities", func() any {
		consumer := create(jetstream.ConsumerConfig{Durable: "sorted", FilterSubject: "sorted", PriorityPolicy: jetstream.PriorityPolicyPrioritized, PriorityGroups: []string{"g"}})
		group := jetstream.FetchPriorityGroup("g")
		last := must(consumer.Fetch(1, group, jetstream.FetchPrioritized(3)))
		first := must(consumer.Fetch(1, group, jetstream.FetchPrioritized(1)))
		must(0, c.Flush())
		config := stream.CachedInfo().Config
		config.Subjects = append(config.Subjects, "sorted")
		must(js.UpdateStream(ctx, config))
		must(js.Publish(ctx, "sorted", []byte("1")))
		must(js.Publish(ctx, "sorted", []byte("2")))
		return []any{describeAll(first, nil), describeAll(last, nil)}
	})
	check("samples of confirmations", func() any {
		events := must(c.SubscribeSync("$JS.EVENT.METRIC.CONSUMER.ACK.WORK.*"))
		consumer := create(jetstream.ConsumerConfig{Durable: "sampled", FilterSubject: "work.0", SampleFrequency: "100%"})
		must(0, must(consumer.Next()).Ack())
		m := must(events.NextMsg(wait))
		var event map[string]any
		must(0, json.Unmarshal(m.Data, &event))
		for _, name := range []string{"id", "timestamp", "ack_time"} {
			if event[name] == nil {
				return "no " + name
			}
			delete(event, name)
		}
		return fmt.Sprint(m.Subject, event)
	})
	check("errors of priorities", func() any {
		var result []any
		for _, wrong := range []jetstream.ConsumerConfig{
			{PriorityPolicy: jetstream.PriorityPolicyOverflow},
			{PriorityGroups: []string{"g"}},
			{PriorityPolicy: jetstream.PriorityPolicyOverflow, PriorityGroups: []string{"a b"}},
			{PriorityPolicy: jetstream.PriorityPolicyOverflow, PriorityGroups: []string{""}},
			// Not an error: it means all.
			{SampleFrequency: "150%"},
		} {
			_, err := stream.CreateConsumer(ctx, wrong)
			result = append(result, err)
		}
		return result
	})
}

func streamsOfOthers(ctx context.Context) {
	check("read a stream of another account", func() any {
		a, b := connect("SHARED_STREAMS", nats.UserInfo("a", "p")), connect("SHARED_STREAMS", nats.UserInfo("b", "p"))
		defer a.Close()
		defer b.Close()
		own := must(jetstream.New(a))
		must(own.CreateStream(ctx, jetstream.StreamConfig{Name: "GO", Subjects: []string{"go.*"}, Storage: jetstream.MemoryStorage}))
		for i := range 5 {
			must(own.Publish(ctx, "go.x", fmt.Append(nil, i)))
		}
		js := must(jetstream.NewWithAPIPrefix(b, "FROM.A"))
		consumer := must(js.CreateConsumer(ctx, "GO", jetstream.ConsumerConfig{Durable: "D", AckPolicy: jetstream.AckExplicitPolicy}))
		result := []any{describeAll(consumer.Fetch(3)), b.Flush()}
		result = append(result, must(js.ResetConsumerToSequence(ctx, "GO", "D", 2)).AckFloor, describeAll(consumer.Fetch(1)))
		result = append(result, must(js.PauseConsumer(ctx, "GO", "D", time.Now().Add(time.Hour))).Paused, must(js.ResumeConsumer(ctx, "GO", "D")).Paused)
		m := must(consumer.Next())
		result = append(result, m.DoubleAck(ctx), must(consumer.Info(ctx)).AckFloor.Stream)

		old := must(b.JetStream(nats.APIPrefix("FROM.A")))
		sub := must(old.SubscribeSync("go.*", nats.BindStream("GO"), nats.DeliverSubject("to.b.go"), nats.EnableFlowControl(), nats.IdleHeartbeat(time.Second),
			nats.ConsumerName("P"), nats.AckExplicit()))
		for range 5 {
			m := must(sub.NextMsg(wait))
			i := must(m.Metadata())
			result = append(result, m.Subject, string(m.Data), i.Sequence, m.AckSync())
		}
		return append(result, must(sub.ConsumerInfo()).AckFloor.Stream, own.DeleteStream(ctx, "GO"))
	})
}

func backupAndRestore(c *nats.Conn, js jetstream.JetStream, state func(jetstream.Stream, ...jetstream.StreamInfoOpt) string,
	storage jetstream.StorageType) string {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s := must(js.CreateStream(ctx, jetstream.StreamConfig{Name: "BACKUP", Storage: storage, Subjects: []string{"backup.*"}}))
	// Has nothing yet, so its place is the start of the stream.
	must(s.CreateConsumer(ctx, jetstream.ConsumerConfig{Durable: "waiting", AckPolicy: jetstream.AckExplicitPolicy, DeliverPolicy: jetstream.DeliverNewPolicy}))
	for i := range 2000 {
		must(js.PublishAsync(fmt.Sprintf("backup.%d", i%7), bytes.Repeat(fmt.Append(nil, i), 200)))
	}
	<-js.PublishAsyncComplete()
	must(0, s.DeleteMsg(ctx, 5))
	consumer := must(s.CreateConsumer(ctx, jetstream.ConsumerConfig{Durable: "worker", AckPolicy: jetstream.AckExplicitPolicy, FilterSubject: "backup.1"}))
	must(0, must(consumer.Next()).DoubleAck(ctx))
	must(consumer.Next())
	before := state(s, jetstream.WithDeletedDetails(true))

	sub := must(c.SubscribeSync("chunks"))
	var snapshot struct {
		Config, State json.RawMessage
		Error         *jetstream.APIError
	}
	answer := must(c.Request("$JS.API.STREAM.SNAPSHOT.BACKUP", []byte(`{"deliver_subject":"chunks","chunk_size":10000}`), wait))
	must(0, json.Unmarshal(answer.Data, &snapshot))
	var chunks [][]byte
	for {
		m := must(sub.NextMsg(wait))
		if len(m.Data) == 0 {
			break
		}
		chunks = append(chunks, m.Data)
		if m.Reply != "" {
			must(0, m.Respond(nil))
		}
	}
	must(0, js.DeleteStream(ctx, "BACKUP"))

	request := must(json.Marshal(map[string]any{"config": snapshot.Config, "state": snapshot.State}))
	var restore struct {
		Subject string `json:"deliver_subject"`
	}
	must(0, json.Unmarshal(must(c.Request("$JS.API.STREAM.RESTORE.BACKUP", request, wait)).Data, &restore))
	for _, chunk := range append(chunks, nil) {
		answer = must(c.Request(restore.Subject, chunk, wait))
	}
	var created struct{ Error *jetstream.APIError }
	must(0, json.Unmarshal(answer.Data, &created))
	s = must(js.Stream(ctx, "BACKUP"))
	consumer = must(s.Consumer(ctx, "worker"))
	i := must(consumer.Info(ctx))
	kept := fmt.Sprint(i.Delivered.Stream, i.AckFloor.Stream, i.NumAckPending, i.NumPending, " ", must(must(consumer.Next()).Metadata()).Sequence,
		must(must(must(s.Consumer(ctx, "waiting")).Next()).Metadata()).Sequence)
	last := must(s.GetMsg(ctx, 2000))
	next := must(js.Publish(ctx, "backup.x", nil)).Sequence
	same := state(must(js.Stream(ctx, "BACKUP")), jetstream.WithDeletedDetails(true))
	must(0, js.DeleteStream(ctx, "BACKUP"))
	return fmt.Sprint(snapshot.Error, created.Error, len(chunks) > 1, before, " ", last.Subject, len(last.Data), next, " ", same, " ", kept)
}
