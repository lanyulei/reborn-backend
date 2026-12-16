package biz

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
)

// fakeHelpSource 内存里的帮助文档来源：清单即 entries，原文按「语言/标识」取。
type fakeHelpSource struct {
	entries  []HelpEntry
	contents map[string]string
	fetched  int
	err      error
}

func (f *fakeHelpSource) Enabled() bool { return true }

func (f *fakeHelpSource) Manifest(context.Context) ([]HelpEntry, error) { return f.entries, f.err }

func (f *fakeHelpSource) Content(_ context.Context, e HelpEntry) (string, error) {
	f.fetched++
	body := f.contents[e.SourceLocale+"/"+e.Slug]
	if helpDigest(body) != e.SHA256 {
		return "", ErrHelpContentMismatch
	}
	return body, nil
}

// put 放进一篇文档（清单条目 + 原文）；同一语言同一标识再放一次即改内容。
func (f *fakeHelpSource) put(locale, slug, body string) {
	f.contents[locale+"/"+slug] = body
	e := HelpEntry{Locale: locale, Slug: slug, Title: "标题 " + slug, SourceLocale: locale, SHA256: helpDigest(body)}
	for i := range f.entries {
		if f.entries[i].Locale == locale && f.entries[i].Slug == slug {
			f.entries[i] = e
			return
		}
	}
	f.entries = append(f.entries, e)
}

func helpDigest(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// grantLocker 恒把锁给调用方。
type grantLocker struct{}

func (grantLocker) TryLock(context.Context, string) (func(), bool, error) {
	return func() {}, true, nil
}

type helpEnv struct {
	uc     *HelpSyncUsecase
	source *fakeHelpSource
	spaces *fakeSpaceRepo
	docs   *fakeDocumentRepo
	vers   *fakeVersionRepo
	space  *SpaceUsecase
	doc    *DocumentUsecase
}

func newHelpEnv() *helpEnv {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	space, spaces := newSpaceUsecaseForTest()
	e := &helpEnv{
		source: &fakeHelpSource{contents: map[string]string{}}, spaces: spaces, docs: newFakeDocumentRepo(), vers: &fakeVersionRepo{}, space: space,
	}
	e.doc = NewDocumentUsecase(DocumentDeps{
		Spaces: space, Docs: e.docs, Versions: e.vers, Chunks: fakeChunkRepo{}, Links: fakeLinkRepo{}, Index: fakeIndexRepo{},
		Files: &fakeIngestFiles{}, Txm: fakeTxm{}, Dir: fakeDirectory{},
	})
	e.uc = NewHelpSyncUsecase(HelpSyncDeps{Source: e.source, Spaces: spaces, Docs: e.doc, Locker: grantLocker{}, Cfg: NewConfig(nil), Logger: logger})
	return e
}

// byRef 托管空间里某篇帮助文档（按语言 + 标识找）。
func (e *helpEnv) byRef(locale, slug string) *Document {
	for _, d := range e.docs.docs {
		if d.Source == SourceHelp && d.SourceRef == slug && e.spaces.spaces[d.SpaceID].HelpLocale == locale {
			return d
		}
	}
	return nil
}

func (e *helpEnv) run(t *testing.T) int {
	t.Helper()
	n, err := e.uc.Run(context.Background())
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	return n
}

// 首次全量建档发布；清单不变时一篇都不写、也不去取原文；改了的只发布那一篇的新版本；清单里拿掉的下线。
func TestHelpSyncReconciles(t *testing.T) {
	t.Parallel()
	e := newHelpEnv()
	e.source.put("zh-CN", "guide/a", "# 甲\n\n正文甲")
	e.source.put("zh-CN", "guide/b", "# 乙\n\n正文乙")
	e.source.put("en-US", "guide/a", "# A\n\nbody a")

	if n := e.run(t); n != 3 {
		t.Fatalf("first run wrote %d documents, want 3", n)
	}
	a := e.byRef("zh-CN", "guide/a")
	if a == nil || a.Status != DocStatusPublished || a.Version != 1 || a.OwnerID != SystemActor || a.SourceHash != helpDigest("# 甲\n\n正文甲") {
		t.Fatalf("zh-CN guide/a = %+v", a)
	}
	if e.byRef("en-US", "guide/a") == nil || e.byRef("en-US", "guide/b") != nil {
		t.Fatal("en-US space must hold guide/a only")
	}
	fetched := e.source.fetched
	if n := e.run(t); n != 0 || e.source.fetched != fetched {
		t.Fatalf("unchanged manifest wrote %d documents and fetched %d bodies, want 0 and 0", n, e.source.fetched-fetched)
	}

	e.source.put("zh-CN", "guide/a", "# 甲\n\n正文甲（改）")
	e.source.entries = e.source.entries[:len(e.source.entries)-1] // 拿掉 en-US 的唯一一篇：该语言整个没了。
	e.source.entries = append(e.source.entries[:1], e.source.entries[2:]...)
	if n := e.run(t); n != 3 {
		t.Fatalf("changed manifest wrote %d documents, want 3 (one republished, two removed)", n)
	}
	if a = e.byRef("zh-CN", "guide/a"); a == nil || a.Version != 2 || !strings.Contains(a.Content, "（改）") {
		t.Fatalf("zh-CN guide/a after change = %+v", a)
	}
	if e.byRef("zh-CN", "guide/b") != nil || e.byRef("en-US", "guide/a") != nil {
		t.Fatal("documents dropped from the manifest must be removed")
	}
}

// 帮助文档是公开的产品说明，里面的口令字样是示例：同步不做密钥扫描；接口则不接受帮助文档这个来源，
// 不能借它绕过扫描。
func TestHelpSyncSkipsSecretScan(t *testing.T) {
	t.Parallel()
	e := newHelpEnv()
	const body = "```yaml\nkey_password: COSIGN_PASSWORD\npassword: \"Sup3rS3cret!Value\"\n```"
	if err := checkContent(body); !errors.Is(err, ErrSecretDetected) {
		t.Fatalf("fixture must trip the secret scan, got %v", err)
	}
	e.source.put("zh-CN", "guide/a", body)
	if n := e.run(t); n != 1 || e.byRef("zh-CN", "guide/a") == nil {
		t.Fatalf("run wrote %d documents; a help document with a sample credential must sync", n)
	}
	_, err := e.doc.Create(context.Background(), tOwner, CreateDocumentInput{SpaceID: tPub, Title: "x", Content: body, Source: SourceHelp})
	if !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("create with the help source via the API path: error = %v, want ErrInvalidArgument", err)
	}
}

// 一篇的原文与清单摘要对不上只跳过这一篇，后面的照常同步；下一轮对上了再补。
func TestHelpSyncSkipsMismatch(t *testing.T) {
	t.Parallel()
	e := newHelpEnv()
	e.source.put("zh-CN", "guide/a", "正文甲")
	e.source.put("zh-CN", "guide/b", "正文乙")
	e.source.contents["zh-CN/guide/a"] = "别的内容"

	if n := e.run(t); n != 1 || e.byRef("zh-CN", "guide/a") != nil || e.byRef("zh-CN", "guide/b") == nil {
		t.Fatalf("run wrote %d documents; guide/a must be skipped and guide/b synced", n)
	}
	e.source.contents["zh-CN/guide/a"] = "正文甲"
	if n := e.run(t); n != 1 || e.byRef("zh-CN", "guide/a") == nil {
		t.Fatalf("second run wrote %d documents, want guide/a caught up", n)
	}
}

// 清单不合法整份拒收：不建空间、不写也不下线任何文档。
func TestHelpSyncRejectsBadManifest(t *testing.T) {
	t.Parallel()
	good := HelpEntry{Locale: "zh-CN", Slug: "guide/a", Title: "甲", SourceLocale: "zh-CN", SHA256: helpDigest("x")}
	for name, mutate := range map[string]func(*HelpEntry){
		"path traversal": func(h *HelpEntry) { h.Slug = "guide/../../etc/passwd" },
		"single segment": func(h *HelpEntry) { h.Slug = "guide" },
		"bad locale":     func(h *HelpEntry) { h.SourceLocale = "../zh" },
		"empty title":    func(h *HelpEntry) { h.Title = "  " },
		"bad digest":     func(h *HelpEntry) { h.SHA256 = "abc" },
	} {
		e := newHelpEnv()
		e.source.put("zh-CN", "guide/keep", "保留")
		e.run(t)
		bad := good
		mutate(&bad)
		e.source.entries = []HelpEntry{bad}
		if _, err := e.uc.Run(context.Background()); !errors.Is(err, errHelpManifest) {
			t.Errorf("%s: Run() error = %v, want errHelpManifest", name, err)
		}
		if e.byRef("zh-CN", "guide/keep") == nil {
			t.Errorf("%s: a rejected manifest must not remove existing documents", name)
		}
	}
	if err := checkHelpEntries(nil); !errors.Is(err, errHelpManifest) {
		t.Errorf("empty manifest: error = %v, want errHelpManifest", err)
	}
	if err := checkHelpEntries([]HelpEntry{good, good}); !errors.Is(err, errHelpManifest) {
		t.Errorf("duplicate entry: error = %v, want errHelpManifest", err)
	}
}

// 托管空间对任何人（含超级管理员）只读：空间与其中的文档都改不了、删不掉，读照常。
func TestHelpSpaceReadOnly(t *testing.T) {
	t.Parallel()
	e := newHelpEnv()
	e.source.put("zh-CN", "guide/a", "正文甲")
	e.run(t)
	ctx := context.Background()
	doc := e.byRef("zh-CN", "guide/a")
	for _, user := range []string{tAdmin, tOwner} {
		acc, err := e.space.Resolve(ctx, user)
		if err != nil || acc.Level(doc.SpaceID) != LevelRead {
			t.Fatalf("%s level on help space = %d, %v; want read", user, acc.Level(doc.SpaceID), err)
		}
		name := "x"
		if _, err := e.space.Update(ctx, user, doc.SpaceID, SpacePatch{Name: &name}); !errors.Is(err, ErrForbidden) {
			t.Errorf("%s update help space: error = %v, want ErrForbidden", user, err)
		}
		if _, err := e.doc.Update(ctx, user, doc.ID, DocumentPatch{Title: &name}); !errors.Is(err, ErrForbidden) {
			t.Errorf("%s update help document: error = %v, want ErrForbidden", user, err)
		}
		if err := e.doc.Delete(ctx, user, doc.ID); !errors.Is(err, ErrForbidden) {
			t.Errorf("%s delete help document: error = %v, want ErrForbidden", user, err)
		}
		if _, err := e.doc.Create(ctx, user, CreateDocumentInput{SpaceID: doc.SpaceID, Title: "新", Content: "正文"}); !errors.Is(err, ErrForbidden) {
			t.Errorf("%s create in help space: error = %v, want ErrForbidden", user, err)
		}
		if _, err := e.doc.Get(ctx, user, doc.ID, ""); err != nil {
			t.Errorf("%s read help document: error = %v", user, err)
		}
	}
	// 普通空间不受影响。
	if acc, _ := e.space.Resolve(ctx, tAdmin); acc.Level(tPriv) != LevelManage {
		t.Errorf("admin level on a normal space = %d, want manage", acc.Level(tPriv))
	}
}

// 检索按界面语言只留一种帮助文档：不填或不合法取缺省语言；「相关知识」一概不要。
func TestSearchHelpLocale(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		in   SearchInput
		want string
	}{
		"given":    {SearchInput{Locale: "en-US"}, "en-US"},
		"empty":    {SearchInput{}, DefaultHelpLocale},
		"invalid":  {SearchInput{Locale: "' OR 1=1"}, DefaultHelpLocale},
		"excluded": {SearchInput{Locale: "en-US", ExcludeHelp: true}, ""},
	} {
		if got := tc.in.helpLocale(); got != tc.want {
			t.Errorf("%s: helpLocale() = %q, want %q", name, got, tc.want)
		}
	}
	e := newOptEnv()
	if _, err := e.docs.ListRelated(context.Background(), tReader, "monitor_rule", "r1", "重启", 5); err != nil {
		t.Fatalf("ListRelated() error = %v", err)
	}
	if e.chunks.scope.HelpLocale != "" {
		t.Errorf("related search kept help locale %q, want none", e.chunks.scope.HelpLocale)
	}
}
