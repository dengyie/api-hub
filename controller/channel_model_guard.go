package controller

import (
	"fmt"
	"strings"

	"github.com/dengyie/apihub/common"
	"github.com/dengyie/apihub/model"
)

// normalizeModelNameKey 把模型名归一化为大小写与常见分隔符（- . _ : 空白）无关的比对键，
// 用于写侧拦截「minimax-m3-1-flash vs minimax-m3.1-flash」「hy4flash vs hy4-flash」
// 「MiniMax-H3 vs minimax-h3」这类仅差标点或大小写的错拼分叉；保留 '/' 与字母数字。
func normalizeModelNameKey(name string) string {
	var b strings.Builder
	b.Grow(len(name))
	for _, r := range strings.ToLower(name) {
		switch r {
		case '-', '.', '_', ':', ' ', '\t', '\r', '\n':
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

// loadCanonicalChannelModels 从有效模型目录（models 未软删且启用）与其它启用中的
// abilities 汇总「归一化键 -> 全站标准模型名」。
// 当某个归一化键尚未入目录时，按 abilities 中在用渠道数最多（同数取字典序最小）
// 的名称作为规范名。model.DB 未初始化或精简测试库缺少表时安全返回空表。
func loadCanonicalChannelModels(excludeChannelID int) map[string]string {
	canonical := make(map[string]string)
	if model.DB == nil {
		return canonical
	}

	if model.DB.Migrator().HasTable("models") {
		var catalog []string
		err := model.DB.Table("models").
			Where("deleted_at IS NULL AND status = 1").
			Order("id ASC").
			Pluck("model_name", &catalog).Error
		if err == nil {
			for _, name := range catalog {
				name = strings.TrimSpace(name)
				if name == "" {
					continue
				}
				norm := normalizeModelNameKey(name)
				if norm == "" {
					continue
				}
				if _, exists := canonical[norm]; !exists {
					canonical[norm] = name
				}
			}
		}
	}

	if model.DB.Migrator().HasTable("abilities") {
		type abilityAgg struct {
			Model string
			Cnt   int64
		}
		var rows []abilityAgg
		query := model.DB.Table("abilities").
			Select("model, COUNT(*) AS cnt").
			Where("enabled = 1")
		if excludeChannelID > 0 {
			query = query.Where("channel_id != ?", excludeChannelID)
		}
		err := query.Group("model").Order("cnt DESC, model ASC").Scan(&rows).Error
		if err == nil {
			for _, row := range rows {
				name := strings.TrimSpace(row.Model)
				if name == "" {
					continue
				}
				norm := normalizeModelNameKey(name)
				if norm == "" {
					continue
				}
				if _, exists := canonical[norm]; !exists {
					canonical[norm] = name
				}
			}
		}
	}

	return canonical
}

func validateChannelModels(modelsCSV string, modelMapping *string, excludeChannelID int) error {
	canonical := loadCanonicalChannelModels(excludeChannelID)
	return validateChannelModelsAndMapping(modelsCSV, modelMapping, excludeChannelID, canonical)
}

func validateChannelModelsAndMapping(modelsCSV string, modelMapping *string, _ int, canonical map[string]string) error {
	if strings.TrimSpace(modelsCSV) == "" {
		return nil
	}

	rawParts := strings.Split(modelsCSV, ",")
	exactSet := make(map[string]struct{}, len(rawParts))
	normSeen := make(map[string]string, len(rawParts))

	for _, raw := range rawParts {
		if raw == "" {
			continue
		}
		if strings.ContainsAny(raw, "\r\n\t") || raw != strings.TrimSpace(raw) || strings.Contains(raw, "  ") {
			return fmt.Errorf("模型名 %q 包含首尾空白或非法空白字符，请清理后再保存", raw)
		}
		if _, dup := exactSet[raw]; dup {
			return fmt.Errorf("模型列表包含重复模型 %q", raw)
		}
		norm := normalizeModelNameKey(raw)
		if norm == "" {
			return fmt.Errorf("模型名 %q 无效", raw)
		}
		if prev, dupNorm := normSeen[norm]; dupNorm && prev != raw {
			return fmt.Errorf("同渠道内模型 %q 与 %q 仅存在大小写或标点差异，请只保留统一命名并在 model_mapping 中映射上游名", raw, prev)
		}
		if canon, ok := canonical[norm]; ok && canon != "" && canon != raw {
			return fmt.Errorf("模型名 %q 与全站标准模型 %q 仅存在大小写或标点/分隔符差异；请改用 %q 并通过 model_mapping 将其映射为 %q",
				raw, canon, canon, raw)
		}
		exactSet[raw] = struct{}{}
		normSeen[norm] = raw
	}

	if modelMapping == nil {
		return nil
	}
	trimmedMap := strings.TrimSpace(*modelMapping)
	if trimmedMap == "" || trimmedMap == "{}" {
		return nil
	}
	parsed := make(map[string]string)
	if err := common.Unmarshal([]byte(trimmedMap), &parsed); err != nil {
		// 合法性已由 validateModelMappingJSON 检查；此处防呆守卫不重复报 JSON 解析错误。
		return nil
	}
	for src := range parsed {
		if _, ok := exactSet[src]; ok {
			continue
		}
		normSrc := normalizeModelNameKey(src)
		if matchModel, near := normSeen[normSrc]; near && matchModel != src {
			return fmt.Errorf("model_mapping 中的键 %q 与当前渠道模型 %q 仅存在大小写或分隔符差异，会导致映射静默失效，请改为 %q",
				src, matchModel, matchModel)
		}
	}
	return nil
}
