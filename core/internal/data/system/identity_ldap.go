package data

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"

	"github.com/go-ldap/ldap/v3"
)

// ldapTimeout 目录服务器单次操作（绑定 / 查询）的超时。
const ldapTimeout = 10 * time.Second

// ldapConnect 连接目录服务器：经出站地址策略拨号；ldaps:// 直接 TLS，ldap:// 可选 StartTLS。
func (g *identityGateway) ldapConnect(ctx context.Context, c *biz.IdentityProviderConfig) (*ldap.Conn, error) {
	u, err := url.Parse(c.LDAPURL)
	if err != nil {
		return nil, errors.New("ldap url is invalid")
	}
	host, port := u.Hostname(), u.Port()
	secure := u.Scheme == "ldaps"
	if port == "" {
		port = "389"
		if secure {
			port = "636"
		}
	}
	// 自签证书的内网环境可以关掉校验（界面上有风险提示）；缺省校验证书与主机名。
	tlsConfig := &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12, InsecureSkipVerify: c.LDAPSkipVerify} //nolint:gosec // G402：由管理员按身份源显式开启
	raw, err := g.dialer.DialContext(ctx, "tcp", net.JoinHostPort(host, port))
	if err != nil {
		return nil, fmt.Errorf("ldap dial: %w", err)
	}
	// 整条连接的硬期限：握手、绑定、查询加起来不超过它（库的 SetTimeout 只管等响应，不管握手与写）。
	_ = raw.SetDeadline(time.Now().Add(3 * ldapTimeout))
	if secure {
		tlsConn := tls.Client(raw, tlsConfig)
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			_ = raw.Close()
			return nil, fmt.Errorf("ldap tls handshake: %w", err)
		}
		raw = tlsConn
	}
	conn := ldap.NewConn(raw, secure)
	conn.SetTimeout(ldapTimeout)
	conn.Start()
	if c.LDAPStartTLS {
		if err := conn.StartTLS(tlsConfig); err != nil {
			_ = conn.Close()
			return nil, fmt.Errorf("ldap starttls: %w", err)
		}
	}
	return conn, nil
}

// ldapAuth 「先查后绑」：用服务账号按过滤条件找到唯一的用户条目，再用该条目的 DN 与用户口令绑定校验。
// 账号不存在、匹配到多条、口令错误统一返回 biz.ErrInvalidCredentials（不区分，防枚举）。
// 调用方保证 password 非空（空口令的绑定会被目录服务器当作匿名绑定放行）；这里再挡一次。
func (g *identityGateway) ldapAuth(ctx context.Context, p *biz.IdentityProvider, bindPassword, username, password string) (*biz.ExternalProfile, error) {
	if password == "" {
		return nil, biz.ErrInvalidCredentials
	}
	c := &p.Config
	conn, err := g.ldapConnect(ctx, c)
	if err != nil {
		return nil, err
	}
	defer func() { _ = conn.Close() }()
	if err := conn.Bind(c.LDAPBindDN, bindPassword); err != nil {
		return nil, fmt.Errorf("ldap service account bind: %w", err)
	}
	usernameAttr, nameAttr, emailAttr := c.LDAPAttrs()
	result, err := conn.Search(ldap.NewSearchRequest(
		c.LDAPBaseDN, ldap.ScopeWholeSubtree, ldap.NeverDerefAliases, 2, int(ldapTimeout.Seconds()), false,
		c.LDAPFilter(ldap.EscapeFilter(username)), []string{usernameAttr, nameAttr, emailAttr}, nil))
	if err != nil {
		// 命中多于一条时服务器按 size limit 报错：与「找不到唯一用户」同口径。
		if ldap.IsErrorWithCode(err, ldap.LDAPResultSizeLimitExceeded) {
			return nil, biz.ErrInvalidCredentials
		}
		return nil, fmt.Errorf("ldap search: %w", err)
	}
	if len(result.Entries) != 1 {
		return nil, biz.ErrInvalidCredentials
	}
	entry := result.Entries[0]
	if err := conn.Bind(entry.DN, password); err != nil {
		if ldap.IsErrorWithCode(err, ldap.LDAPResultInvalidCredentials) {
			return nil, biz.ErrInvalidCredentials
		}
		return nil, fmt.Errorf("ldap user bind: %w", err)
	}
	// 外部唯一标识取登录名属性（目录里的规范写法，不是用户输入的原文），统一小写：AD / OpenLDAP 的登录名不区分大小写。
	subject := strings.ToLower(strings.TrimSpace(entry.GetAttributeValue(usernameAttr)))
	if subject == "" {
		return nil, fmt.Errorf("ldap entry has no %s attribute", usernameAttr)
	}
	email := strings.TrimSpace(entry.GetAttributeValue(emailAttr))
	return &biz.ExternalProfile{
		Subject: subject, Username: subject, Name: strings.TrimSpace(entry.GetAttributeValue(nameAttr)),
		Email: email, EmailVerified: email != "",
	}, nil
}
