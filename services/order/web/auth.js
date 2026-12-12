(function () {
  "use strict";
  const $ = (id) => document.getElementById(id);
  const names = { google: "Google", facebook: "Facebook", linkedin_oidc: "LinkedIn" };
  const auth = { enabled: null, user: null, csrf: null, ready: null };
  let previousFocus;
  function close() {
    if ($("login-dialog").close) $("login-dialog").close();
    else $("login-dialog").removeAttribute("open");
    previousFocus?.focus();
  }
  function show(message = "Sign in to continue") {
    previousFocus = document.activeElement;
    $("login-message").textContent = message;
    if (!$("login-dialog").open) {
      if ($("login-dialog").showModal) $("login-dialog").showModal();
      else $("login-dialog").setAttribute("open", "");
    }
    $("login-close").focus();
  }
  async function refresh() {
    try {
      const { response, data } = await window.PartStreamModel.requestJson("/auth/session", { cache: "no-store" });
      if (!response.ok || typeof data.enabled !== "boolean") throw Error("Sign-in unavailable");
      auth.enabled = data.enabled;
      auth.user = data.user;
      auth.csrf = data.csrf_token;
      $("account-controls").hidden = !data.enabled;
      $("sign-in").hidden = !!data.user;
      $("sign-out").hidden = !data.user;
      $("account-name").textContent = data.user ? `Hi, ${data.user.name}` : "";
      $("login-providers").replaceChildren();
      for (const provider of data.providers || []) {
        if (!names[provider]) continue;
        const link = document.createElement("a");
        link.className = "button button-secondary provider-button";
        link.href = `/auth/login/${provider}`;
        link.textContent = `Continue with ${names[provider]}`;
        $("login-providers").append(link);
      }
      $("auth-retry").hidden = true;
      window.dispatchEvent(new CustomEvent("partstream-auth", { detail: data }));
      return data;
    } catch {
      auth.enabled = null;
      auth.user = null;
      auth.csrf = null;
      $("account-controls").hidden = false;
      $("sign-in").hidden = false;
      $("sign-out").hidden = true;
      $("account-name").textContent = "";
      $("login-providers").replaceChildren();
      $("auth-retry").hidden = false;
      window.dispatchEvent(new CustomEvent("partstream-auth", { detail: { enabled: null, user: null } }));
      throw new Error("Sign-in is temporarily unavailable. Please try again.");
    }
  }
  auth.refresh = refresh;
  auth.show = show;
  auth.headers = () => auth.csrf ? { "X-CSRF-Token": auth.csrf } : {};
  auth.requireLogin = async (message) => {
    const data = await refresh();
    if (!data.enabled) throw Error("Sign-in is not enabled. Please try again when customer sign-in is available.");
    if (data.user) return true;
    show(message);
    return false;
  };
  $("login-close").addEventListener("click", close);
  $("auth-retry").addEventListener("click", async () => {
    try { await refresh(); show(); }
    catch (error) { $("login-message").textContent = error.message; }
  });
  $("sign-in").addEventListener("click", async () => {
    try { await refresh(); show(); }
    catch (error) { show(error.message); }
  });
  $("sign-out").addEventListener("click", async () => {
    $("sign-out").disabled = true;
    try {
      const { response } = await window.PartStreamModel.requestJson("/auth/logout", { method: "POST", headers: auth.headers() });
      if (!response.ok && response.status !== 401) throw Error("Couldn’t sign out. Refresh and try again.");
      await refresh();
    } catch (error) { show(error.message); }
    finally { $("sign-out").disabled = false; }
  });
  window.PartStreamAuth = auth;
  auth.ready = refresh();
  auth.ready.catch(() => {}); // Public browsing stays available during auth outages.
})();
