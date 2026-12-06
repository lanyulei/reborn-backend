package biz

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"gopkg.in/yaml.v3"
)

// ---------------------------------------------------------------------------
// GitOps 配置文件的编辑（纯函数）：把本次发布的镜像写进配置仓库里的一个 YAML 文件。
//
// 原则是「只动该动的那一行」：先在节点树上完成修改，同时记下对应的文本改动（替换标量、改键名、在某行后插入）；
// 文本改动应用后重新解析，与修改后的节点树逐节点比对，一致才采用——注释、空行、缩进、引号、键序都原样保留。
// 文本改动表达不了（流式写法、多行标量、要删键、要新建中间映射）或比对不一致时，退回整份重新编码
// （yaml.v3 保留注释与键序，缩进按原文件的 2 / 4 空格）。
// ---------------------------------------------------------------------------

// GitOpsMaxFileBytes 配置文件的字节上限（读取与写回都按它判）。
const GitOpsMaxFileBytes = 1 << 20

// 写进文件的值与配置里的键的字符集。值只可能是镜像引用的某一部分（仓库 / 标签 / 摘要 / 完整引用），
// 不含空白、引号、# 与换行，所以无论落在哪种 YAML 上下文都不会改变文档结构。
var (
	gitopsValuePattern = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9._:/@-]{0,511}$`)
	gitopsKeySegment   = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_/-]{0,62}$`)
)

// gitopsMaxKeyDepth 点路径的最大段数。
const gitopsMaxKeyDepth = 16

// validGitOpsKey 报告点路径是否合法（每段为映射键或序列下标；键名本身含点的不支持）。
func validGitOpsKey(key string) bool {
	parts := strings.Split(key, ".")
	if len(key) > 255 || len(parts) > gitopsMaxKeyDepth {
		return false
	}
	for _, p := range parts {
		if !gitopsKeySegment.MatchString(p) {
			return false
		}
	}
	return true
}

// imageParts 把 repo[:tag][@digest] 拆成三段。
func imageParts(image string) (repo, tag, digest string) {
	ref, digest, _ := strings.Cut(image, "@")
	if i := strings.LastIndex(ref, ":"); i > strings.LastIndex(ref, "/") {
		return ref[:i], ref[i+1:], digest
	}
	return ref, "", digest
}

// editGitOpsFile 按绑定的 GitOps 配置把 image 写进 src，返回新内容与是否有变化（无变化时原样返回 src）。
// 错误一律是 ErrGitOpsInvalid（带原因）；原因里不含文件内容。
func editGitOpsFile(src []byte, g *GitOpsDeploy, image string) ([]byte, bool, error) {
	if len(src) > GitOpsMaxFileBytes {
		return nil, false, detail(ErrGitOpsInvalid, "the file exceeds %d bytes", GitOpsMaxFileBytes)
	}
	if !gitopsValuePattern.MatchString(image) {
		return nil, false, detail(ErrGitOpsInvalid, "the image reference contains characters that cannot be written safely")
	}
	e, err := newYAMLEditor(src)
	if err != nil {
		return nil, false, err
	}
	switch g.Kind {
	case cc.GitOpsKustomize:
		err = e.kustomize(g, image)
	case cc.GitOpsYAMLPath:
		err = e.yamlPath(g, image)
	case cc.GitOpsHelmValue:
		err = e.helmValue(g, image)
	default:
		err = fmt.Errorf("unknown kind %q", g.Kind)
	}
	if err != nil {
		return nil, false, detail(ErrGitOpsInvalid, "%s", err.Error())
	}
	if !e.changed {
		return src, false, nil
	}
	out, err := e.render()
	if err != nil {
		return nil, false, detail(ErrGitOpsInvalid, "%s", err.Error())
	}
	if len(out) > GitOpsMaxFileBytes {
		return nil, false, detail(ErrGitOpsInvalid, "the edited file would exceed %d bytes", GitOpsMaxFileBytes)
	}
	return out, !bytes.Equal(out, src), nil
}

// ---------------------------------------------------------------------------
// 三种更新方式
// ---------------------------------------------------------------------------

// kustomize 更新（或追加）images 里的一项：有摘要时缺省写 digest 并去掉 newTag；pin=tag 时反之。
func (e *yamlEditor) kustomize(g *GitOpsDeploy, image string) error {
	root, err := e.rootMapping(0)
	if err != nil {
		return err
	}
	repo, tag, digest := imageParts(image)
	name := firstNonEmpty(g.ImageName, repo)
	pin := g.Pin
	if pin == "" {
		pin = GitOpsPinTag
		if digest != "" {
			pin = GitOpsPinDigest
		}
	}
	want, drop, value := "digest", "newTag", digest
	if pin == GitOpsPinTag {
		want, drop, value = "newTag", "digest", tag
	}
	if value == "" {
		return fmt.Errorf("the version has no image %s to pin", pin)
	}
	entry := func() *yaml.Node {
		item := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		appendPair(item, "name", strNode(name))
		if name != repo {
			appendPair(item, "newName", strNode(repo))
		}
		appendPair(item, want, strNode(value))
		return item
	}
	_, images := mapGet(root, "images")
	switch {
	case images == nil:
		e.addPair(root, "images", &yaml.Node{Kind: yaml.SequenceNode, Tag: "!!seq", Content: []*yaml.Node{entry()}})
		return nil
	case isNull(images):
		// images: 后面是空值：文本上没有可靠的插入位置。
		*images = yaml.Node{Kind: yaml.SequenceNode, Tag: "!!seq", Content: []*yaml.Node{entry()}}
		e.textual, e.changed = false, true
		return nil
	case images.Kind != yaml.SequenceNode:
		return errors.New("images is not a list")
	}
	for _, item := range images.Content {
		if _, n := mapGet(item, "name"); item.Kind != yaml.MappingNode || n == nil || n.Value != name {
			continue
		}
		if k, cur := mapGet(item, "newName"); cur != nil {
			if err := e.setScalar(k, cur, repo); err != nil {
				return err
			}
		} else if name != repo {
			e.addPair(item, "newName", strNode(repo))
		}
		wk, wv := mapGet(item, want)
		dk, dv := mapGet(item, drop)
		switch {
		case wv != nil:
			if err := e.setScalar(wk, wv, value); err != nil {
				return err
			}
			if dv != nil {
				e.removePair(item, drop)
			}
		case dv != nil:
			// 只有另一种固定方式的那一行：改键名 + 改值，仍是一行的改动。
			e.renameKey(dk, want)
			return e.setScalar(dk, dv, value)
		default:
			e.addPair(item, want, strNode(value))
		}
		return nil
	}
	e.appendItem(images, entry())
	return nil
}

// yamlPath 把点路径指到的标量改成镜像的某一部分；路径不存在时报错（不替用户新建键，免得写错路径时悄悄加出一个没人读的键）。
func (e *yamlEditor) yamlPath(g *GitOpsDeploy, image string) error {
	if g.Doc < 0 || int(g.Doc) >= len(e.docs) {
		return fmt.Errorf("the file has %d YAML document(s); document index %d does not exist", len(e.docs), g.Doc)
	}
	_, tag, digest := imageParts(image)
	value := image
	switch g.ValueFormat {
	case GitOpsValueTag:
		value = tag
	case GitOpsValueDigest:
		value = digest
	}
	if value == "" {
		return fmt.Errorf("the version has no image %s", g.ValueFormat)
	}
	doc := e.docs[g.Doc]
	if len(doc.Content) == 0 {
		return errors.New("the YAML document is empty")
	}
	var key *yaml.Node
	cur := doc.Content[0]
	parts := strings.Split(g.Key, ".")
	for i, p := range parts {
		at := strings.Join(parts[:i+1], ".")
		switch cur.Kind {
		case yaml.MappingNode:
			if key, cur = mapGet(cur, p); cur == nil {
				return fmt.Errorf("key %q does not exist in the file", at)
			}
		case yaml.SequenceNode:
			idx, err := strconv.Atoi(p)
			if err != nil || idx < 0 || idx >= len(cur.Content) {
				return fmt.Errorf("%q is not a valid index into a list of %d item(s)", at, len(cur.Content))
			}
			key, cur = nil, cur.Content[idx]
		default:
			return fmt.Errorf("%q is not a mapping or a list", strings.Join(parts[:i], "."))
		}
	}
	return e.setScalar(key, cur, value)
}

// helmValue 更新 values 文件：image_key 指到镜像映射（写 repository / tag，文件里已有 digest 键时一并写；已有 registry
// 键时把仓库地址的主机部分拆给它），或 tag_key 指到只放标签的单个键。缺的键会补上。
func (e *yamlEditor) helmValue(g *GitOpsDeploy, image string) error {
	root, err := e.rootMapping(0)
	if err != nil {
		return err
	}
	repo, tag, digest := imageParts(image)
	if g.TagKey != "" {
		if tag == "" {
			return errors.New("the version has no image tag")
		}
		parts := strings.Split(g.TagKey, ".")
		parent, err := e.ensureMapping(root, parts[:len(parts)-1])
		if err != nil {
			return err
		}
		return e.setKey(parent, parts[len(parts)-1], tag)
	}
	m, err := e.ensureMapping(root, strings.Split(g.ImageKey, "."))
	if err != nil {
		return err
	}
	if _, reg := mapGet(m, "registry"); reg != nil && !isNull(reg) {
		if host, rest, ok := strings.Cut(repo, "/"); ok && (strings.ContainsAny(host, ".:") || host == "localhost") {
			if err := e.setKey(m, "registry", host); err != nil {
				return err
			}
			repo = rest
		}
	}
	if err := e.setKey(m, "repository", repo); err != nil {
		return err
	}
	_, dv := mapGet(m, "digest")
	switch {
	case tag != "":
		if err := e.setKey(m, "tag", tag); err != nil {
			return err
		}
	case dv == nil || digest == "":
		return errors.New("the version has no image tag and the file has no digest key")
	}
	if dv != nil && digest != "" {
		return e.setKey(m, "digest", digest)
	}
	return nil
}

// ---------------------------------------------------------------------------
// 编辑器
// ---------------------------------------------------------------------------

// textEdit 一处文本改动：在 off 处删 del 个字节、插入 ins。
type textEdit struct {
	off, del int
	ins      string
}

// yamlEditor 同时维护节点树（权威）与文本改动（尽力而为）。
type yamlEditor struct {
	src   []byte
	docs  []*yaml.Node
	lines []int // 每行的起始偏移（下标 = 行号 - 1）
	edits []textEdit
	// textual 文本改动仍能完整表达已做的修改；changed 是否有过修改。
	textual bool
	changed bool
}

func newYAMLEditor(src []byte) (*yamlEditor, error) {
	docs, err := decodeYAMLDocs(src)
	if err != nil {
		return nil, detail(ErrGitOpsInvalid, "the file is not valid YAML")
	}
	if len(docs) == 0 {
		return nil, detail(ErrGitOpsInvalid, "the file has no YAML document")
	}
	e := &yamlEditor{src: src, docs: docs, lines: []int{0}, textual: true}
	for i, b := range src {
		if b == '\n' {
			e.lines = append(e.lines, i+1)
		}
	}
	return e, nil
}

func decodeYAMLDocs(src []byte) ([]*yaml.Node, error) {
	var docs []*yaml.Node
	dec := yaml.NewDecoder(bytes.NewReader(src))
	for {
		var doc yaml.Node
		err := dec.Decode(&doc)
		if errors.Is(err, io.EOF) {
			return docs, nil
		}
		if err != nil {
			return nil, err
		}
		docs = append(docs, &doc)
	}
}

func (e *yamlEditor) rootMapping(doc int) (*yaml.Node, error) {
	d := e.docs[doc]
	if len(d.Content) == 0 || d.Content[0].Kind != yaml.MappingNode {
		return nil, errors.New("the top level of the file is not a mapping")
	}
	return d.Content[0], nil
}

// offset 节点的字节偏移；位置不可信（行列越界）时返回 -1。yaml.v3 的列按字符计。
func (e *yamlEditor) offset(n *yaml.Node) int {
	if n.Line < 1 || n.Line > len(e.lines) || n.Column < 1 {
		return -1
	}
	off := e.lines[n.Line-1]
	for i := 1; i < n.Column; i++ {
		if off >= len(e.src) || e.src[off] == '\n' {
			return -1
		}
		_, size := utf8.DecodeRune(e.src[off:])
		off += size
	}
	return off
}

// token 标量在原文里占的字节区间；定位不了返回 ok=false。
func (e *yamlEditor) token(n *yaml.Node) (off, length int, ok bool) {
	if off = e.offset(n); off < 0 || off >= len(e.src) || n.Kind != yaml.ScalarNode || strings.Contains(n.Value, "\n") {
		return 0, 0, false
	}
	switch n.Style &^ yaml.TaggedStyle {
	case 0:
		if n.Value == "" || !bytes.HasPrefix(e.src[off:], []byte(n.Value)) {
			return 0, 0, false
		}
		return off, len(n.Value), true
	case yaml.DoubleQuotedStyle, yaml.SingleQuotedStyle:
		q := e.src[off]
		if q != '"' && q != '\'' {
			return 0, 0, false
		}
		for i := off + 1; i < len(e.src) && e.src[i] != '\n'; i++ {
			switch {
			case q == '"' && e.src[i] == '\\':
				i++
			case e.src[i] == q && q == '\'' && i+1 < len(e.src) && e.src[i+1] == '\'':
				i++
			case e.src[i] == q:
				return off, i - off + 1, true
			}
		}
	}
	return 0, 0, false
}

// scalarText 值写进文件时的文本：沿用原来的引号；不带引号会被解析成非字符串（如 1.10、20261206、true）时加双引号。
func scalarText(value string, style yaml.Style) string {
	switch {
	case style&yaml.SingleQuotedStyle != 0:
		return "'" + value + "'"
	case style&yaml.DoubleQuotedStyle != 0 || !plainIsString(value):
		return `"` + value + `"`
	}
	return value
}

func plainIsString(value string) bool {
	var doc yaml.Node
	if err := yaml.Unmarshal([]byte(value), &doc); err != nil || len(doc.Content) != 1 {
		return false
	}
	n := doc.Content[0]
	return n.Kind == yaml.ScalarNode && n.Tag == "!!str" && n.Value == value
}

// setScalar 把标量节点 n 改成字符串 value；key 为它在映射里的键节点（序列元素为 nil），空值时靠键定位。
func (e *yamlEditor) setScalar(key, n *yaml.Node, value string) error {
	if n.Kind != yaml.ScalarNode {
		return errors.New("the target is not a scalar value")
	}
	if !gitopsValuePattern.MatchString(value) {
		return errors.New("the value contains characters that cannot be written safely")
	}
	if n.Tag == "!!str" && n.Value == value {
		return nil
	}
	style := n.Style & (yaml.SingleQuotedStyle | yaml.DoubleQuotedStyle)
	if off, length, ok := e.token(n); ok {
		e.edits = append(e.edits, textEdit{off: off, del: length, ins: scalarText(value, style)})
	} else if !e.fillEmpty(key, n, value) {
		e.textual = false
	}
	// 锚点保留；其余（标签、块标量样式）归一成普通字符串。
	*n = yaml.Node{
		Kind: yaml.ScalarNode, Tag: "!!str", Value: value, Style: style, Anchor: n.Anchor,
		HeadComment: n.HeadComment, LineComment: n.LineComment, FootComment: n.FootComment, Line: n.Line, Column: n.Column,
	}
	e.changed = true
	return nil
}

// setKey 设置映射里的字符串键：已有则改值，没有则补上。
func (e *yamlEditor) setKey(m *yaml.Node, key, value string) error {
	if k, v := mapGet(m, key); v != nil {
		return e.setScalar(k, v, value)
	}
	if !gitopsValuePattern.MatchString(value) {
		return errors.New("the value contains characters that cannot be written safely")
	}
	e.addPair(m, key, strNode(value))
	return nil
}

// renameKey 改键名（键为不带引号的普通标量时才有文本改动）。
func (e *yamlEditor) renameKey(k *yaml.Node, name string) {
	if off, length, ok := e.token(k); ok && k.Style == 0 {
		e.edits = append(e.edits, textEdit{off: off, del: length, ins: name})
	} else {
		e.textual = false
	}
	k.Value = name
	e.changed = true
}

// removePair 删掉映射里的一个键（没有对应的文本改动：整份重新编码）。
func (e *yamlEditor) removePair(m *yaml.Node, key string) {
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			m.Content = append(m.Content[:i], m.Content[i+2:]...)
			e.textual, e.changed = false, true
			return
		}
	}
}

// fillEmpty 空值（如 tag: 后面什么都没有）：把值接在键的冒号后面。不是这种情形返回 false。
func (e *yamlEditor) fillEmpty(key, n *yaml.Node, value string) bool {
	if key == nil || n.Value != "" || n.Style != 0 {
		return false
	}
	off, length, ok := e.token(key)
	if !ok || off+length >= len(e.src) || e.src[off+length] != ':' {
		return false
	}
	e.edits = append(e.edits, textEdit{off: off + length + 1, ins: " " + scalarText(value, 0)})
	return true
}

// addPair 给映射补一个键（值为字符串标量，或只含一个字符串映射的序列）：在映射最后一行之后插入同缩进的新行。
func (e *yamlEditor) addPair(m *yaml.Node, key string, value *yaml.Node) {
	text := key + ": " + scalarText(value.Value, 0)
	if value.Kind == yaml.SequenceNode {
		// 与 kustomize 的惯用写法一致：序列项不比键多缩进。
		text = key + ":\n" + itemText(value.Content[0])
	}
	e.insertAfter(m, indentLines(text, m.Column-1))
	appendPair(m, key, value)
	e.changed = true
}

// appendItem 给序列追加一项（字符串映射）：在序列最后一行之后插入。
func (e *yamlEditor) appendItem(seq, item *yaml.Node) {
	e.insertAfter(seq, indentLines(itemText(item), seq.Column-1))
	seq.Content = append(seq.Content, item)
	e.changed = true
}

// itemText 序列项（字符串映射）的块式文本：首键跟在 "- " 后面，其余键缩进两格对齐。
func itemText(item *yaml.Node) string {
	var lines []string
	for i := 0; i+1 < len(item.Content); i += 2 {
		lines = append(lines, item.Content[i].Value+": "+scalarText(item.Content[i+1].Value, 0))
	}
	return "- " + strings.Join(lines, "\n  ")
}

// insertAfter 在容器节点的最后一行之后插入若干整行。容器须是块式且非空；最后一个文档的顶层映射直接接到文件末尾，
// 其余按子孙节点的行号定位（其中有多行标量时行号不可靠，放弃文本改动）。
func (e *yamlEditor) insertAfter(n *yaml.Node, text string) {
	if n.Style&yaml.FlowStyle != 0 || len(n.Content) == 0 || n.Column < 1 {
		e.textual = false
		return
	}
	last := e.docs[len(e.docs)-1]
	line := lastLine(n)
	switch {
	case len(last.Content) > 0 && last.Content[0] == n, line >= len(e.lines):
		// 接到文件末尾：没有结尾换行时先补一个。
		ins := text + "\n"
		if len(e.src) > 0 && e.src[len(e.src)-1] != '\n' {
			ins = "\n" + ins
		}
		e.edits = append(e.edits, textEdit{off: len(e.src), ins: ins})
	case line < 0:
		e.textual = false
	default:
		e.edits = append(e.edits, textEdit{off: e.lines[line], ins: text + "\n"})
	}
}

// ensureMapping 沿键路径取映射，缺的中间映射新建（新建时放弃文本改动）。
func (e *yamlEditor) ensureMapping(root *yaml.Node, path []string) (*yaml.Node, error) {
	cur := root
	for i, p := range path {
		_, next := mapGet(cur, p)
		switch {
		case next == nil:
			next = &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
			appendPair(cur, p, next)
			e.textual, e.changed = false, true
		case isNull(next):
			*next = yaml.Node{Kind: yaml.MappingNode, Tag: "!!map", HeadComment: next.HeadComment, FootComment: next.FootComment}
			e.textual, e.changed = false, true
		case next.Kind != yaml.MappingNode:
			return nil, fmt.Errorf("%q is not a mapping in the file", strings.Join(path[:i+1], "."))
		}
		cur = next
	}
	return cur, nil
}

// render 产出新内容：文本改动可用且重新解析后与节点树一致时采用，否则整份重新编码。
func (e *yamlEditor) render() ([]byte, error) {
	if e.textual {
		if out, ok := e.applyEdits(); ok {
			if docs, err := decodeYAMLDocs(out); err == nil && len(docs) == len(e.docs) {
				same := true
				for i := range docs {
					same = same && nodesEqual(docs[i], e.docs[i])
				}
				if same {
					return out, nil
				}
			}
		}
	}
	return e.encode()
}

func (e *yamlEditor) applyEdits() ([]byte, bool) {
	edits := append([]textEdit(nil), e.edits...)
	sort.SliceStable(edits, func(i, j int) bool { return edits[i].off < edits[j].off })
	var out bytes.Buffer
	pos := 0
	for _, ed := range edits {
		if ed.off < pos || ed.off+ed.del > len(e.src) {
			return nil, false
		}
		out.Write(e.src[pos:ed.off])
		out.WriteString(ed.ins)
		pos = ed.off + ed.del
	}
	out.Write(e.src[pos:])
	return out.Bytes(), true
}

// encode 整份重新编码：缩进按原文件（2 或 4 空格），保留开头的文档分隔符。
func (e *yamlEditor) encode() ([]byte, error) {
	var out bytes.Buffer
	if bytes.HasPrefix(e.src, []byte("---")) {
		out.WriteString("---\n")
	}
	enc := yaml.NewEncoder(&out)
	enc.SetIndent(detectIndent(e.src))
	for _, d := range e.docs {
		if err := enc.Encode(d); err != nil {
			return nil, errors.New("the file could not be re-encoded")
		}
	}
	if err := enc.Close(); err != nil {
		return nil, errors.New("the file could not be re-encoded")
	}
	return out.Bytes(), nil
}

// detectIndent 第一处缩进行的空格数：4 及以上按 4，其余按 2。
func detectIndent(src []byte) int {
	for line := range bytes.SplitSeq(src, []byte("\n")) {
		trimmed := bytes.TrimLeft(line, " ")
		if n := len(line) - len(trimmed); n > 0 && len(trimmed) > 0 && trimmed[0] != '#' {
			if n >= 4 {
				return 4
			}
			return 2
		}
	}
	return 2
}

// ---------------------------------------------------------------------------
// 节点小工具
// ---------------------------------------------------------------------------

func strNode(v string) *yaml.Node { return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: v} }

func isNull(n *yaml.Node) bool { return n.Kind == yaml.ScalarNode && n.Tag == "!!null" }

// mapGet 取映射里的键与值节点；不是映射或没有该键返回 nil。
func mapGet(m *yaml.Node, key string) (k, v *yaml.Node) {
	if m == nil || m.Kind != yaml.MappingNode {
		return nil, nil
	}
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			return m.Content[i], m.Content[i+1]
		}
	}
	return nil, nil
}

func appendPair(m *yaml.Node, key string, value *yaml.Node) {
	m.Content = append(m.Content, strNode(key), value)
}

// lastLine 节点（含子孙）占到的最后一行；其中有多行标量、别名或位置缺失时返回 -1（行号不可靠）。
func lastLine(n *yaml.Node) int {
	if n.Line < 1 || n.Kind == yaml.AliasNode ||
		(n.Kind == yaml.ScalarNode && (strings.Contains(n.Value, "\n") || n.Style&(yaml.LiteralStyle|yaml.FoldedStyle) != 0)) {
		return -1
	}
	last := n.Line
	for _, c := range n.Content {
		l := lastLine(c)
		if l < 0 {
			return -1
		}
		last = max(last, l)
	}
	return last
}

// nodesEqual 两棵节点树在语义上是否一致（忽略样式、注释、位置）。
func nodesEqual(a, b *yaml.Node) bool {
	if a.Kind != b.Kind || len(a.Content) != len(b.Content) || a.Anchor != b.Anchor {
		return false
	}
	if a.Kind == yaml.ScalarNode && (a.Value != b.Value || a.ShortTag() != b.ShortTag()) {
		return false
	}
	if a.Kind == yaml.AliasNode && a.Value != b.Value {
		return false
	}
	for i := range a.Content {
		if !nodesEqual(a.Content[i], b.Content[i]) {
			return false
		}
	}
	return true
}

// indentLines 每行前加 n 个空格。
func indentLines(text string, n int) string {
	pad := strings.Repeat(" ", max(n, 0))
	return pad + strings.ReplaceAll(text, "\n", "\n"+pad)
}
