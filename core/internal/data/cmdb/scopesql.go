package data

import (
	"encoding/json"
	"strconv"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	"github.com/lanyulei/reborn/backend/kit/dbx"
)

// 数据范围在 SQL 里的统一写法。各查询此前各自拼「类型 IN (...) AND 环境 IN (...)」；范围改成逐角色
// 判定后还要多一个「落在某一条授权里」的条件，集中在这里，免得各处写法走样。

// grantsPredicate 资源（表别名 alias）落在某一条授权里；placeholder 是绑定授权 JSON 的占位符（如 "$3"）。
// 授权的类型 / 环境为 null 表示该维度不限。
func grantsPredicate(alias, placeholder string) string {
	return "EXISTS (SELECT 1 FROM jsonb_to_recordset(" + placeholder + "::jsonb) AS g(m text[], e text[])" +
		" WHERE (g.m IS NULL OR " + alias + ".model_code = ANY(g.m)) AND (g.e IS NULL OR " + alias + ".env = ANY(g.e)))"
}

// grantsArg 授权列表的绑定值（JSON 文本）；没有授权返回 nil（SQL NULL）。
func grantsArg(grants []biz.ScopeGrant) any {
	if len(grants) == 0 {
		return nil
	}
	raw, _ := json.Marshal(grants) // 只有字符串切片，不会失败
	return string(raw)
}

// appendScope 以资源表别名 alias 生成数据范围条件（每条以 " AND " 开头）并追加绑定值，占位符从
// len(args)+1 起。nil 的维度不限，非 nil 的空集合即无结果。
func appendScope(scope biz.ScopeFilter, alias string, args []any) (string, []any) {
	conds := ""
	if scope.ModelCodes != nil {
		args = append(args, dbx.TextArray(scope.ModelCodes))
		conds += " AND " + alias + ".model_code = ANY($" + strconv.Itoa(len(args)) + ")"
	}
	if scope.Envs != nil {
		args = append(args, dbx.TextArray(scope.Envs))
		conds += " AND " + alias + ".env = ANY($" + strconv.Itoa(len(args)) + ")"
	}
	if len(scope.Grants) > 0 {
		args = append(args, grantsArg(scope.Grants))
		conds += " AND " + grantsPredicate(alias, "$"+strconv.Itoa(len(args)))
	}
	return conds, args
}
