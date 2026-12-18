package serverapp

import "github.com/dexadata/dexaflow/internal/config"

// iapWarnings reports auth.provider: iap settings that boot accepts but that
// leave a gap an operator should know about (ADR 0120).
func iapWarnings(c config.AuthSection) []configWarning {
	if c.Provider != config.AuthProviderIAP {
		return nil
	}
	var out []configWarning
	if !c.IAP.RequireAssertion {
		const key = "auth.iap.require_assertion"
		out = append(out, configWarning{
			Msg: key + " is false: a session cookie or API token is accepted on a request that did not pass " +
				"through Identity-Aware Proxy, so anyone who reaches the server another way (a port-forward, a " +
				"Service exposed by mistake) and holds a credential is let in, and a session stays valid after IAP " +
				"stops admitting its owner. Leave it true unless something in front of the server already blocks " +
				"every path but the load balancer",
			Key:        key,
			Value:      "false",
			MissingKey: key,
		})
	}
	if len(c.IAP.BreakGlassEmails) == 0 {
		const key = "auth.iap.break_glass_emails"
		out = append(out, configWarning{
			Msg: "auth.provider: iap with an empty " + key + " rejects every password login, so an IAP or Google " +
				"outage, or a wrong audience, leaves nobody able to reach the control plane, including whoever has " +
				"to fix it. List at least one local admin address there (Helm: auth.iap.breakGlassEmails)",
			Key:        key,
			Value:      "",
			MissingKey: key,
		})
	}
	if c.IAP.DefaultRole == "" {
		const key = "auth.iap.default_role"
		out = append(out, configWarning{
			Msg: key + " is empty: the assertion carries no groups, so a person signing in for the first time gets " +
				"no role and sees nothing until an administrator grants one",
			Key:        key,
			Value:      "",
			MissingKey: key,
		})
	}
	return out
}
