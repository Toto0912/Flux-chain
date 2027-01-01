//go:build dbtest

package httpapi

import (
	"testing"

	"github.com/Toto0912/Flux-chain/panel/internal/permission"
)

func settingsEdit(before, changes Row) Row {
	values := Row{}
	for k := range changes {
		values[k] = before[k]
	}
	return Row{"original": values, "changes": changes}
}

func siteEdit(before, changes Row) Row {
	r := settingsEdit(before, changes)
	if changes.Has(permission.Hours) || changes.Has(permission.CapMiB) {
		r["protectionRevision"] = before["protectionRevision"]
	}
	return r
}

func botEdit(before, changes Row) Row {
	r := settingsEdit(before, changes)
	if changes.Has("botToken") {
		orig := r["original"].(Row)
		delete(orig, "botToken")
		orig["updatedTime"] = before.I("updatedTime")
	}
	r["expectedVersion"] = before.I("updatedTime")
	return r
}

func subscriptionEdit(before, changes Row) Row {
	r := settingsEdit(before, changes)
	r["expectedChatId"] = before.S("chatId")
	r["expectedBoundTime"] = before.I("boundTime")
	return r
}

func TestWebsiteFieldEdits(t *testing.T) {
	x := site(t, "config_edits")
	const save = "config/update"
	get := func() Row { return x.adminAPI("config/list", nil, 0).row() }
	a := get()
	x.adminAPI(save, Row{"app_name": "legacy"}, 409)
	x.adminAPI("config/update-single", Row{"name": "app_name", "value": "legacy"}, 409)
	x.adminAPI(save, siteEdit(a, Row{"app_name": "Site A"}), 0)
	x.adminAPI(save, siteEdit(a, Row{dnsInterval: "60"}), 0)
	x.adminAPI(save, siteEdit(a, Row{"app_name": "Site B", "ip": "localhost:9000"}), 409)
	x.adminAPI("config/update-single", siteEdit(a, Row{dnsInterval: "90"}), 409)
	x.adminAPI("config/update-single", siteEdit(a, Row{dnsInterval: "90", "ip": "localhost:9000"}), -1)
	x.adminAPI(save, siteEdit(a, Row{"nftDnsPending": "false"}), -1)
	if v := get(); v.S("app_name") != "Site A" || v.S(dnsInterval) != "60" || v.S("ip") != a.S("ip") {
		t.Fatal(v)
	}
	x.adminAPI(save, siteEdit(a, Row{permission.Hours: "4"}), 0)
	p := get()
	x.adminAPI(save, siteEdit(a, Row{permission.Hours: "4"}), 0)
	x.adminAPI(save, siteEdit(a, Row{permission.CapMiB: "200", "app_name": "Other"}), 409)
	x.adminAPI(save, settingsEdit(p, Row{permission.CapMiB: "200"}), 409)
	if v := get(); v.S("protectionRevision") != p.S("protectionRevision") || v.S("app_name") != "Site A" || v.S(permission.CapMiB) != a.S(permission.CapMiB) {
		t.Fatal(v)
	}
	x.adminAPI(save, siteEdit(p, Row{permission.CapMiB: "200", dnsInterval: ""}), 0)
	if v := get(); v.S(permission.Hours) != "4" || v.S(permission.CapMiB) != "200" || v.S(dnsInterval) != "" {
		t.Fatal(v)
	}
}

func TestNotificationFieldEdits(t *testing.T) {
	x := newBotFixture(t, "reminder_edits")
	const bot = "telegram/admin/config/update"
	const save = "telegram/notify/update"
	getBot := func() Row { return x.adminAPI("telegram/admin/config", nil, 0).row() }
	get := func() Row { return x.member("telegram/status", nil, 0).row() }
	first := getBot()
	credentials := x.config()
	x.adminAPI(bot, botEdit(first, Row{"alertChatId": "123460"}), 0)
	x.adminAPI(bot, botEdit(first, Row{"enabled": false}), 409)
	next := getBot()
	x.adminAPI(bot, botEdit(next, Row{"alertChatId": ""}), 0)
	if now := x.config(); now.S("alert_chat_id") != "" || !now.Bool("enabled") || now.S("bot_token_enc") != credentials.S("bot_token_enc") || now.I("notify_epoch") != credentials.I("notify_epoch") {
		t.Fatal("unrelated patch changed bot credentials or epoch")
	}
	x.adminAPI(bot, botEdit(getBot(), Row{"nodeAlertEnabled": "false"}), -1)
	x.subscribe()
	a := get()
	x.member(save, Row{"notifyEnabled": false}, 409)
	x.member(save, subscriptionEdit(a, Row{"notifyExpireDays": 9}), 0)
	x.member(save, subscriptionEdit(a, Row{"notifyRemainFlowGb": 25}), 0)
	x.member(save, subscriptionEdit(a, Row{"notifyRemainFlowGb": 25}), 0)
	x.member(save, subscriptionEdit(a, Row{"notifyEnabled": false, "notifyExpireDays": 7}), 409)
	if v := get(); !v.Bool("notifyEnabled") || v.I("notifyExpireDays") != 9 || v.I("notifyRemainFlowGb") != 25 {
		t.Fatal(v)
	}
	x.member(save, subscriptionEdit(a, Row{"notifyEnabled": false}), 0)
	x.member(save, subscriptionEdit(a, Row{"notifyExpireDays": nil}), -1)
	if v := get(); v.Bool("notifyEnabled") || v.I("notifyExpireDays") != 9 || v.I("notifyRemainFlowGb") != 25 {
		t.Fatal(v)
	}
	x.exec("UPDATE user SET telegram_bound_time=? WHERE id=?", millis(), x.uid)
	x.member(save, subscriptionEdit(a, Row{"notifyEnabled": true}), 409)
}
