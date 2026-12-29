// AUTH lets the users store go before it sets the caller's rights - TODO 1099.
//
// set_acl reads the space overrides through get_auth(). In a cluster get_auth()
// takes copy_mu, and a get_auth() that holds copy_mu waits for the store's write
// latch to refill it. AUTH held a read lock on the store across set_acl, so the
// two waited on each other and every later AUTH on the node queued behind them.
//
// The caller here checks, inside set_acl, that the store's write latch can be
// taken. It can't while AUTH still holds its read lock. No threads, no timing.
#include "rpc_caller.h"
#include "auth_api.h"

#include <cstdio>
#include <string>
#include <string_view>
#include <vector>

barch::shard_ptr get_auth();

static int failures = 0;
static void check(bool ok, const std::string& what) {
    std::printf("  %-62s %s\n", what.c_str(), ok ? "pass" : "FAIL");
    if (!ok) ++failures;
}

struct probe : rpc_caller {
    int sets = 0;
    bool store_free = true;
    void set_acl(const std::string& user, const heap::vector<bool>& acl) override {
        auto a = get_auth();
        if (a->get_latch().try_lock())
            a->get_latch().unlock();
        else
            store_free = false;
        ++sets;
        rpc_caller::set_acl(user, acl);
    }
};

int main() {
    rpc_caller admin;
    std::vector<std::string_view> add = {"ACL", "SETUSER", "locktester", "on", ">pw", "+read"};
    check(admin.call(add, ::ACL) == 0, "ACL SETUSER locktester");

    probe p;
    std::vector<std::string_view> auth = {"AUTH", "locktester", "pw"};
    check(p.call(auth, ::AUTH) == 0, "AUTH locktester");
    // the base constructor's AUTH of `default` ran before this override existed
    check(p.sets == 1, "AUTH set the caller's rights");
    check(p.store_free, "the users store is unlocked while set_acl runs");

    std::vector<std::string_view> bad = {"AUTH", "locktester", "wrong"};
    check(p.call(bad, ::AUTH) != 0, "a wrong secret is still refused");

    std::vector<std::string_view> del = {"ACL", "DEL", "locktester"};
    check(admin.call(del, ::ACL) == 0, "ACL DEL locktester");

    // TODO 1252: authenticate_user respects web password and does not fail open on empty cats
    {
        heap::vector<bool> acl;
        check(authenticate_user("web", "", acl), "passwordless web authenticates with empty secret");
        std::vector<std::string_view> set_web = {"ACL", "SETUSER", "web", "on", ">websecret", "+read"};
        check(admin.call(set_web, ::ACL) == 0, "ACL SETUSER web >websecret");
        check(!authenticate_user("web", "", acl), "web with password rejects empty secret");
        check(!authenticate_user("web", "wrong", acl), "web with password rejects wrong secret");
        check(authenticate_user("web", "websecret", acl), "web with password accepts right secret");
        // restore default passwordless web
        std::vector<std::string_view> del_web = {"ACL", "DEL", "web"};
        check(admin.call(del_web, ::ACL) == 0, "ACL DEL web");
    }

    // TODO 1253: ACL DEL clears per-space overrides and rejects ':' in usernames
    {
        std::vector<std::string_view> bad_colon = {"ACL", "SETUSER", "bad:user", "on", ">pw", "+read"};
        check(admin.call(bad_colon, ::ACL) != 0, "ACL rejects username containing ':'");
        std::vector<std::string_view> add_u = {"ACL", "SETUSER", "spacetester", "on", ">pw", "+read"};
        check(admin.call(add_u, ::ACL) == 0, "ACL SETUSER spacetester");
        heap::string_map<bool> ov;
        ov.emplace("write", true);
        barch::write_space_overrides("spacetester", "priv", ov);
        check(!barch::read_space_overrides("spacetester").empty(), "space override written");
        std::vector<std::string_view> del_u = {"ACL", "DEL", "spacetester"};
        check(admin.call(del_u, ::ACL) == 0, "ACL DEL spacetester");
        check(barch::read_space_overrides("spacetester").empty(), "ACL DEL clears per-space overrides");
    }

    std::printf(failures ? "authlocktest: %d failed\n" : "authlocktest: all passed\n", failures);
    return failures ? 1 : 0;
}
