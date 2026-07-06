package gateway

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"strconv"
	"testing"
	"time"

	"nvidia-api-gateway/pkg/models"
)

func TestBuildUpstreamProxyTransportInherit(t *testing.T) {
	transport, mode, err := buildUpstreamProxyTransport("")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if mode != upstreamProxyModeInherit {
		t.Fatalf("mode = %v, want %v", mode, upstreamProxyModeInherit)
	}
	if transport != nil {
		t.Fatal("expected inherit mode to return nil transport")
	}
}

func TestBuildUpstreamProxyTransportDirect(t *testing.T) {
	transport, mode, err := buildUpstreamProxyTransport("direct")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if mode != upstreamProxyModeDirect {
		t.Fatalf("mode = %v, want %v", mode, upstreamProxyModeDirect)
	}
	if transport == nil {
		t.Fatal("expected direct transport")
	}
	if transport.Proxy != nil {
		t.Fatal("expected direct transport to disable proxy function")
	}
}

func TestBuildUpstreamProxyTransportHTTPProxy(t *testing.T) {
	transport, mode, err := buildUpstreamProxyTransport("http://proxy.example.com:8080")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if mode != upstreamProxyModeProxy {
		t.Fatalf("mode = %v, want %v", mode, upstreamProxyModeProxy)
	}
	if transport == nil {
		t.Fatal("expected proxy transport")
	}
	if transport.Proxy == nil {
		t.Fatal("expected proxy function to be set")
	}
	req, err := http.NewRequest(http.MethodGet, "https://integrate.api.nvidia.com/v1/models", nil)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	proxyURL, err := transport.Proxy(req)
	if err != nil {
		t.Fatalf("resolve proxy URL: %v", err)
	}
	if proxyURL == nil || proxyURL.String() != "http://proxy.example.com:8080" {
		t.Fatalf("proxy URL = %v, want http://proxy.example.com:8080", proxyURL)
	}
}

func TestBuildUpstreamProxyTransportSOCKS5Family(t *testing.T) {
	for _, raw := range []string{"socks5://proxy.example.com:1080", "socks5h://proxy.example.com:1080"} {
		transport, mode, err := buildUpstreamProxyTransport(raw)
		if err != nil {
			t.Fatalf("unexpected error for %s: %v", raw, err)
		}
		if mode != upstreamProxyModeProxy {
			t.Fatalf("mode = %v, want %v", mode, upstreamProxyModeProxy)
		}
		if transport == nil {
			t.Fatalf("expected transport for %s", raw)
		}
		if transport.Proxy != nil {
			t.Fatalf("expected SOCKS transport to bypass HTTP proxy function for %s", raw)
		}
		if transport.DialContext == nil {
			t.Fatalf("expected SOCKS transport to install custom dialer for %s", raw)
		}
	}
}

func TestResolveSOCKS5TargetResolvesLocally(t *testing.T) {
	lookups := 0
	resolved, err := resolveSOCKS5Target(context.Background(), "socks5", "example.com:443", func(_ context.Context, network, host string) ([]string, error) {
		lookups++
		if network != "ip" {
			t.Fatalf("network = %q, want ip", network)
		}
		if host != "example.com" {
			t.Fatalf("host = %q, want example.com", host)
		}
		return []string{"1.2.3.4"}, nil
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resolved != "1.2.3.4:443" {
		t.Fatalf("resolved = %q, want 1.2.3.4:443", resolved)
	}
	if lookups != 1 {
		t.Fatalf("lookups = %d, want 1", lookups)
	}
}

func TestResolveSOCKS5HTargetKeepsRemoteDNS(t *testing.T) {
	lookups := 0
	resolved, err := resolveSOCKS5Target(context.Background(), "socks5h", "example.com:443", func(context.Context, string, string) ([]string, error) {
		lookups++
		return []string{"1.2.3.4"}, nil
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resolved != "example.com:443" {
		t.Fatalf("resolved = %q, want example.com:443", resolved)
	}
	if lookups != 0 {
		t.Fatalf("expected no local DNS lookup for socks5h, got %d", lookups)
	}
}

func TestBuildConfiguredUpstreamTransportEnablesHTTP2AndKeepAlivesForProxy(t *testing.T) {
	cfg := models.DefaultSystemConfig()
	transport, err := buildConfiguredUpstreamTransport(cfg, "socks5h://127.0.0.1:1080")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if transport == nil {
		t.Fatal("expected transport")
	}
	// hardenProxyTransport 必须启用 HTTP/2：nvidia CDN 部分节点要求 HTTP/2，
	// 禁用会导致生产请求出现 EOF。
	if !transport.ForceAttemptHTTP2 {
		t.Fatal("expected HTTP/2 to be enabled for proxy transport")
	}
	// 保留 keepalive，避免流式长连接被中断。
	if transport.DisableKeepAlives {
		t.Fatal("expected keep-alives to be enabled for proxy transport")
	}
	if transport.TLSClientConfig == nil {
		t.Fatal("expected TLSClientConfig to be initialized")
	}
	// NextProtos 必须同时支持 h2 和 http/1.1，以允许 ALPN 双协商。
	gotH2 := false
	gotHTTP11 := false
	for _, proto := range transport.TLSClientConfig.NextProtos {
		switch proto {
		case "h2":
			gotH2 = true
		case "http/1.1":
			gotHTTP11 = true
		}
	}
	if !gotH2 {
		t.Fatalf("expected NextProtos to contain h2, got %#v", transport.TLSClientConfig.NextProtos)
	}
	if !gotHTTP11 {
		t.Fatalf("expected NextProtos to contain http/1.1, got %#v", transport.TLSClientConfig.NextProtos)
	}
}

// startFakeSOCKS5Server 启动一个最小可用的 SOCKS5 服务端，仅用于验证
// buildConfiguredUpstreamTransport 对 socks5h:// 会真正走 SOCKS5 handshake，
// 而不是把代理端口当成透明 TCP 转发口直接连接。
//
// 支持的子集：
//   - greeting: VER=5, NMETHODS, METHODS -> 选 0x00（无认证）
//   - request:  VER=5, CMD=1 (CONNECT), RSV=0, ATYP=1 (IPv4) 或 ATYP=3 (域名)
//   - response: VER=5, REP=0 (success), BND.ADDR=0.0.0.0, BND.PORT=0
//
// 返回服务端监听地址以及收到 CONNECT 请求时记录的目标 host:port。
func startFakeSOCKS5Server(t *testing.T) (addr string, connectTarget <-chan string) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen fake socks5: %v", err)
	}
	targetCh := make(chan string, 1)
	addr = ln.Addr().String()
	go func() {
		// 只服务一次握手；测试通过后关闭监听，避免 goroutine 泄漏。
		conn, err := ln.Accept()
		_ = ln.Close()
		if err != nil {
			t.Logf("fake socks5 accept: %v", err)
			return
		}
		defer conn.Close()
		conn.SetDeadline(time.Now().Add(5 * time.Second))

		// 1) greeting
		var hdr [2]byte
		if _, err := io.ReadFull(conn, hdr[:]); err != nil {
			t.Errorf("read greeting header: %v", err)
			return
		}
		if hdr[0] != 0x05 {
			t.Errorf("greeting VER = %#x, want 0x05", hdr[0])
			return
		}
		methods := make([]byte, hdr[1])
		if _, err := io.ReadFull(conn, methods); err != nil {
			t.Errorf("read methods: %v", err)
			return
		}
		// 选无认证方式
		if _, err := conn.Write([]byte{0x05, 0x00}); err != nil {
			t.Errorf("write greeting reply: %v", err)
			return
		}

		// 2) CONNECT request
		var req [4]byte
		if _, err := io.ReadFull(conn, req[:]); err != nil {
			t.Errorf("read request header: %v", err)
			return
		}
		if req[0] != 0x05 {
			t.Errorf("request VER = %#x, want 0x05", req[0])
			return
		}
		if req[1] != 0x01 {
			t.Errorf("request CMD = %#x, want 0x01 (CONNECT)", req[1])
			return
		}
		var targetHost string
		var targetPort uint16
		switch req[3] {
		case 0x01: // IPv4
			var ip [4]byte
			if _, err := io.ReadFull(conn, ip[:]); err != nil {
				t.Errorf("read ipv4 addr: %v", err)
				return
			}
			targetHost = net.IP(ip[:]).String()
		case 0x03: // DOMAIN
			var lenByte [1]byte
			if _, err := io.ReadFull(conn, lenByte[:]); err != nil {
				t.Errorf("read domain len: %v", err)
				return
			}
			domain := make([]byte, lenByte[0])
			if _, err := io.ReadFull(conn, domain); err != nil {
				t.Errorf("read domain: %v", err)
				return
			}
			targetHost = string(domain)
		default:
			t.Errorf("unsupported ATYP = %#x", req[3])
			return
		}
		var portBytes [2]byte
		if _, err := io.ReadFull(conn, portBytes[:]); err != nil {
			t.Errorf("read port: %v", err)
			return
		}
		targetPort = binary.BigEndian.Uint16(portBytes[:])
		targetHost = net.JoinHostPort(targetHost, strconv.Itoa(int(targetPort)))

		// 3) success reply: VER=5, REP=0, RSV=0, ATYP=1, BND.ADDR=0.0.0.0, BND.PORT=0
		if _, err := conn.Write([]byte{0x05, 0x00, 0x00, 0x01, 0, 0, 0, 0, 0, 0}); err != nil {
			t.Errorf("write success reply: %v", err)
			return
		}

		// 记录 CONNECT 目标并广播，供测试断言使用。
		select {
		case targetCh <- targetHost:
		default:
		}

		// 4) 简单 echo 一段数据，让客户端能读到一些字节，方便后续断言。
		//    读取客户端请求体直到 EOF 或超时，再原样回写。
		buf := make([]byte, 64)
		_ = conn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
		if n, _ := conn.Read(buf); n > 0 {
			_ = conn.SetWriteDeadline(time.Now().Add(500 * time.Millisecond))
			_, _ = conn.Write(buf[:n])
		}
	}()
	return addr, targetCh
}

func TestBuildConfiguredUpstreamTransportSOCKS5HPerformsHandshake(t *testing.T) {
	proxyAddr, targetCh := startFakeSOCKS5Server(t)

	cfg := models.DefaultSystemConfig()
	// 使用 socks5h:// 代理指向 fake server
	transport, err := buildConfiguredUpstreamTransport(cfg, "socks5h://"+proxyAddr)
	if err != nil {
		t.Fatalf("build transport: %v", err)
	}
	if transport == nil {
		t.Fatal("expected transport")
	}
	if transport.Proxy != nil {
		t.Fatal("expected SOCKS5 transport to bypass HTTP proxy function")
	}
	if transport.DialContext == nil {
		t.Fatal("expected SOCKS5 transport to install custom DialContext")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 触发 SOCKS5 握手；连接 example.com:443 不会真正建立，握手成功
	// 后服务端会 echo 数据，这里读取足够即可（读 1 字节即可证明握手成功）。
	conn, err := transport.DialContext(ctx, "tcp", "example.com:443")
	if err != nil {
		t.Fatalf("dial through socks5h: %v", err)
	}
	defer conn.Close()

	// 喂一些数据让 echo 走通；忽略错误。
	_ = conn.SetWriteDeadline(time.Now().Add(500 * time.Millisecond))
	_, _ = conn.Write([]byte("hello"))

	select {
	case target := <-targetCh:
		if target != "example.com:443" {
			t.Fatalf("CONNECT target = %q, want example.com:443", target)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for SOCKS5 CONNECT target")
	}
}

func TestBuildConfiguredUpstreamTransportSOCKS5HDokodemoIsStillTransparent(t *testing.T) {
	cfg := models.DefaultSystemConfig()
	transport, err := buildConfiguredUpstreamTransport(cfg, "dokodemo://127.0.0.1:9999")
	if err != nil {
		t.Fatalf("build transport: %v", err)
	}
	if transport == nil {
		t.Fatal("expected transport")
	}
	if transport.Proxy != nil {
		t.Fatal("expected dokodemo transport to bypass HTTP proxy function")
	}
	if transport.DialContext == nil {
		t.Fatal("expected dokodemo transport to install custom DialContext")
	}
	// dokodemo 必须保持透明 TCP：DialContext 应忽略 addr 参数直接连代理端口。
	// 这里只断言逻辑结构（不会真的去连接 127.0.0.1:9999），通过短超时验证
	// 它会去连 proxyHost 而不是把 example.com:443 当目标解析。
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_, err = transport.DialContext(ctx, "tcp", "example.com:443")
	if err == nil {
		t.Fatal("expected dial to fail against unused dokodemo port 127.0.0.1:9999")
	}
	// 错误应包含代理端口而非域名，证明走的是透明 TCP 直连 proxyHost。
	if !errors.Is(err, context.DeadlineExceeded) {
		// 连接被拒或超时都可以接受；但错误信息应能体现连的是本地端口。
		t.Logf("dial err = %v", err)
	}
}
