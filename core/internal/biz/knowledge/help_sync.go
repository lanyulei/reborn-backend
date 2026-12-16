package biz

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/loop"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// 帮助文档同步参数。
const (
	// defaultHelpSyncInterval / minHelpSyncInterval 同步周期的缺省值与下限。
	defaultHelpSyncInterval = 10 * time.Minute
	minHelpSyncInterval     = time.Minute
	// helpSyncBatch 一轮至多写入（新建 / 更新 / 下线）的文档数：写满即收工并让循环立刻再跑一轮。首次同步有几百篇，
	// 分成小批做，单轮不长时间占着选主锁，停机时也能及时退出。跳过的文档不占这个额度，所以后面的文档不会排不上。
	helpSyncBatch = 50
	// helpSyncLock 选主锁：同步本身幂等（唯一约束 + 乐观锁兜底），选主只是不让每个实例各拉一遍。
	helpSyncLock = "knowledge-help-sync"
	// helpSyncNote 同步发布的版本说明。
	helpSyncNote = "帮助文档同步"
	// maxHelpEntries 清单条数上限（语言数 × 文档数；现状约 350）。
	maxHelpEntries = 5000
	// maxHelpSlugLen 文档标识长度上限（落在 source_ref varchar(128) 与 slug varchar(128) 之内）。
	maxHelpSlugLen = 100
	// maxHelpTitleRunes 标题长度上限（与 title varchar(255) 一致）。
	maxHelpTitleRunes = 255
	// helpSpaceType 托管空间的类型。
	helpSpaceType = "general"
)

var (
	// helpLocalePattern 语言标签：zh-CN / en-US 这种形态。
	helpLocalePattern = regexp.MustCompile(`^[a-z]{2,3}(-[A-Za-z0-9]{2,8}){0,2}$`)
	// helpSlugPattern 文档标识：<文档集>/<文件名>，各段只有小写字母、数字、连字符——它会拼进来源地址的路径里。
	helpSlugPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]*(/[a-z0-9][a-z0-9-]*)+$`)
	// helpDigestPattern sha256 的十六进制小写形式。
	helpDigestPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)
	// errHelpManifest 清单不合法：整份拒收，本轮什么都不改（不拿半份清单去下线文档）。
	errHelpManifest = errors.New("knowledge: invalid help manifest")
)

// helpSpaceNames 托管空间在各语言下的名称；清单里出现别的语言时用通用名。
var helpSpaceNames = map[string]string{
	"zh-CN": "帮助文档",
	"zh-TW": "說明文件",
	"en-US": "Help docs",
	"ja-JP": "ヘルプ",
	"ko-KR": "도움말",
}

// validHelpLocale 报告 s 是不是合法的语言标签。
func validHelpLocale(s string) bool {
	return len(s) >= 2 && len(s) <= 16 && helpLocalePattern.MatchString(s)
}

// checkHelpEntries 校验整份清单：语言、标识、标题、摘要的形态，条数上限，同一语言下标识不重复。
func checkHelpEntries(entries []HelpEntry) error {
	if len(entries) == 0 || len(entries) > maxHelpEntries {
		return fmt.Errorf("%w: %d entries", errHelpManifest, len(entries))
	}
	seen := make(map[string]struct{}, len(entries))
	for _, e := range entries {
		title := strings.TrimSpace(e.Title)
		switch {
		case !validHelpLocale(e.Locale), !validHelpLocale(e.SourceLocale):
			return fmt.Errorf("%w: bad locale in %q", errHelpManifest, e.Slug)
		case len(e.Slug) > maxHelpSlugLen, !helpSlugPattern.MatchString(e.Slug):
			return fmt.Errorf("%w: bad slug %q", errHelpManifest, e.Slug)
		case title == "", utf8.RuneCountInString(title) > maxHelpTitleRunes:
			return fmt.Errorf("%w: bad title for %q", errHelpManifest, e.Slug)
		case !helpDigestPattern.MatchString(e.SHA256):
			return fmt.Errorf("%w: bad digest for %q", errHelpManifest, e.Slug)
		}
		key := e.Locale + "\x00" + e.Slug
		if _, dup := seen[key]; dup {
			return fmt.Errorf("%w: duplicate %s %q", errHelpManifest, e.Locale, e.Slug)
		}
		seen[key] = struct{}{}
	}
	return nil
}

// HelpSyncUsecase 把产品内置帮助文档同步进知识库：每种语言一个托管空间，文档按内容摘要对账。
//
// 每一轮都是「全量比对、增量写入」：取前端产出的清单，与托管空间里已有的文档逐篇比摘要——没有的新建并发布，
// 摘要变了的发布新版本，清单里已经没有的下线，一致的不动。首次运行自然是全量；之后只有改过的文档会被写入；
// 定时再跑一遍即修复上一轮失败或被跳过的那些。分块向量按内容摘要复用（ChunkRepo.ReplaceTx），所以改一段话
// 只会重新向量化那几个分块。
type HelpSyncUsecase struct {
	source   HelpSource
	spaces   SpaceRepo
	docs     *DocumentUsecase
	leader   *loop.Leader
	interval time.Duration
	logger   *slog.Logger
	now      func() time.Time
}

// HelpSyncDeps HelpSyncUsecase 的依赖。
type HelpSyncDeps struct {
	Source HelpSource
	Spaces SpaceRepo
	Docs   *DocumentUsecase
	Locker loop.Locker
	Cfg    Config
	Logger *slog.Logger
}

// NewHelpSyncUsecase new a HelpSyncUsecase.
func NewHelpSyncUsecase(d HelpSyncDeps) *HelpSyncUsecase {
	return &HelpSyncUsecase{
		source: d.Source, spaces: d.Spaces, docs: d.Docs, leader: loop.NewLeader(helpSyncLock, d.Locker, d.Logger),
		interval: d.Cfg.HelpSyncInterval, logger: d.Logger, now: time.Now,
	}
}

// Interval 同步周期（循环装配用）。
func (uc *HelpSyncUsecase) Interval() time.Duration { return uc.interval }

// Run 同步一轮（kit/loop 约定：返回写入的文档数，>0 立即进入下一轮）。没有配置来源地址时什么都不做，
// 也不去抢选主锁。
func (uc *HelpSyncUsecase) Run(ctx context.Context) (int, error) {
	if !uc.source.Enabled() {
		return 0, nil
	}
	return uc.leader.Run(ctx, uc.sync)
}

// sync 对账一轮。清单取不到或不合法时整轮放弃、什么都不改。
func (uc *HelpSyncUsecase) sync(ctx context.Context) (int, error) {
	entries, err := uc.source.Manifest(ctx)
	if err != nil {
		return 0, fmt.Errorf("load help manifest: %w", err)
	}
	if err := checkHelpEntries(entries); err != nil {
		return 0, err
	}
	byLocale := map[string][]HelpEntry{}
	for _, e := range entries {
		byLocale[e.Locale] = append(byLocale[e.Locale], e)
	}
	existing, err := uc.spaces.HelpLocales(ctx)
	if err != nil {
		return 0, err
	}
	// 已有托管空间但清单里不再有的语言也要对账（该语言被整个拿掉了）：其中的文档按「清单里已经没有」下线。
	spaceOf := make(map[string]string, len(existing))
	for id, locale := range existing {
		spaceOf[locale] = id
		if _, ok := byLocale[locale]; !ok {
			byLocale[locale] = nil
		}
	}
	locales := make([]string, 0, len(byLocale))
	for locale := range byLocale {
		locales = append(locales, locale)
	}
	slices.Sort(locales)
	total := 0
	for _, locale := range locales {
		if total >= helpSyncBatch {
			break
		}
		n, err := uc.syncLocale(ctx, locale, spaceOf[locale], byLocale[locale], helpSyncBatch-total)
		total += n
		if err != nil {
			return total, err
		}
	}
	if total > 0 {
		uc.logger.InfoContext(ctx, "knowledge: help documents synced", "written", total)
	}
	return total, nil
}

// syncLocale 对账一种语言：至多写入 budget 篇，返回实际写入数。内容层面的失败（摘要对不上、正文被拒收、并发冲突）
// 只跳过那一篇；来源取不到或数据库出错则中止本轮，交给循环退避重试。
func (uc *HelpSyncUsecase) syncLocale(ctx context.Context, locale, spaceID string, entries []HelpEntry, budget int) (int, error) {
	space, err := uc.helpSpace(ctx, locale, spaceID)
	if err != nil {
		return 0, err
	}
	refs, err := uc.docs.docs.HelpRefs(ctx, space.ID)
	if err != nil {
		return 0, err
	}
	have := make(map[string]*HelpDocRef, len(refs))
	for _, r := range refs {
		have[r.SourceRef] = r
	}
	want := make(map[string]struct{}, len(entries))
	slices.SortFunc(entries, func(a, b HelpEntry) int { return strings.Compare(a.Slug, b.Slug) })
	n := 0
	for _, e := range entries {
		want[e.Slug] = struct{}{}
		ref := have[e.Slug]
		if n >= budget || (ref != nil && ref.SourceHash == e.SHA256 && ref.Status == DocStatusPublished) {
			continue
		}
		content, err := uc.source.Content(ctx, e)
		if err == nil {
			err = uc.docs.publishHelp(ctx, space, ref, e, content)
		}
		switch {
		case err == nil:
			n++
		case ctx.Err() == nil && helpSkippable(err):
			uc.logger.WarnContext(ctx, "knowledge: help document skipped", "locale", locale, "slug", e.Slug, "error", err)
		default:
			return n, fmt.Errorf("sync help document %s %s: %w", locale, e.Slug, err)
		}
	}
	for _, r := range refs {
		if _, ok := want[r.SourceRef]; ok || n >= budget {
			continue
		}
		switch err := uc.docs.remove(ctx, r.ID); {
		case err == nil:
			n++
		case errors.Is(err, ErrDocumentNotFound):
		default:
			return n, fmt.Errorf("remove help document %s %s: %w", locale, r.SourceRef, err)
		}
	}
	return n, nil
}

// helpSpace 取某语言的托管空间：已有的按 ID 取，没有的新建。
func (uc *HelpSyncUsecase) helpSpace(ctx context.Context, locale, spaceID string) (*Space, error) {
	if spaceID != "" {
		return uc.spaces.Get(ctx, spaceID)
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	name, ok := helpSpaceNames[locale]
	if !ok {
		name = "Help docs (" + locale + ")"
	}
	now := uc.now()
	// 编码带点号：接口创建的空间编码只允许小写字母、数字、连字符，所以不会与用户建的空间撞上。
	return uc.spaces.EnsureHelp(ctx, &Space{
		ID: id, Code: "help." + strings.ToLower(locale), Name: name, Type: helpSpaceType, Visibility: VisibilityPublic,
		OwnerID: SystemActor, EmbeddingEnabled: true, HelpLocale: locale, CreateUser: SystemActor, CreateTime: now, UpdateTime: now,
	})
}

// helpSkippable 报告失败是否只影响这一篇文档（跳过它，本轮继续）。
func helpSkippable(err error) bool {
	for _, target := range []error{
		ErrHelpContentMismatch, ErrContentTooLarge, ErrInvalidArgument, ErrSlugExists, ErrDocumentConflict, ErrDocumentNotFound,
	} {
		if errors.Is(err, target) {
			return true
		}
	}
	return false
}

// publishHelp 把一篇帮助文档发布进托管空间：ref 为 nil 新建并发布，否则以新内容发布一个新版本；内容摘要与发布
// 同一事务落库——摘要对得上就一定已经发布过这份内容。不做权限判定（托管空间对任何用户只读，只有同步任务写）。
func (uc *DocumentUsecase) publishHelp(ctx context.Context, space *Space, ref *HelpDocRef, e HelpEntry, content string) error {
	if ref == nil {
		doc, _, err := uc.newDocument(SystemActor, space, CreateDocumentInput{
			Title: e.Title, Slug: strings.ReplaceAll(e.Slug, "/", "-"), Content: content, Source: SourceHelp, SourceRef: e.Slug,
		})
		if err != nil {
			return err
		}
		doc.SourceHash = e.SHA256
		return uc.insertDocument(ctx, doc, false, func(ctx context.Context, tx txrun.Tx) error {
			return uc.publishContentTx(ctx, tx, doc, space, SystemActor, doc.Title, doc.Content, helpSyncNote)
		})
	}
	doc, err := uc.docs.Get(ctx, ref.ID)
	if err != nil {
		return err
	}
	title := strings.TrimSpace(e.Title)
	return uc.txm.WithinTx(ctx, func(tx txrun.Tx) error {
		if err := uc.publishContentTx(ctx, tx, doc, space, SystemActor, title, content, helpSyncNote); err != nil {
			return err
		}
		return uc.docs.SetSourceHash(txrun.NewContext(ctx, tx), doc.ID, e.SHA256)
	})
}
