//! Who may act on which user. Every rule takes the caller and the target as
//! they are stored now, and a refusal is an [`Error::Forbidden`] holding the
//! message to show.

use crate::{
    Error,
    types::{Capabilities, Capability},
    user::User,
};

/// The refusal for a caller who isn't an admin, or no longer exists.
pub(crate) fn insufficient_permissions() -> Error {
    forbidden("Insufficient permissions")
}

fn forbidden(message: &str) -> Error {
    Error::Forbidden(message.to_owned())
}

fn is_super_admin(user: &User) -> bool {
    user.capabilities.contains(&Capability::SuperAdmin)
}

fn is_admin(user: &User) -> bool {
    user.capabilities.contains(&Capability::Admin)
}

/// Checks that the caller may manage users at all. Check this before looking
/// up the target, so that others can't learn which users exist.
pub(crate) fn check_can_manage_users(caller: &User) -> Result<(), Error> {
    if caller.has_capability(Capability::Admin) {
        Ok(())
    } else {
        Err(insufficient_permissions())
    }
}

/// Checks that the caller may edit the target's details, set their password
/// and clear their SSO link.
pub(crate) fn check_can_edit(caller: &User, target: &User) -> Result<(), Error> {
    check_can_manage_users(caller)?;
    if is_super_admin(caller) {
        Ok(())
    } else if is_super_admin(target) {
        Err(forbidden("Only Super Admin can edit a Super Admin user"))
    } else if is_admin(target) && caller.id != target.id {
        Err(forbidden("Only Super Admin can edit an Admin user"))
    } else {
        Ok(())
    }
}

/// Checks that the caller may edit the target and give them `new_role`, which
/// can be the role they already have.
///
/// # Errors
///
/// Returns `Error::Forbidden` if the caller may not.
pub fn check_can_update(caller: &User, target: &User, new_role: &Capabilities) -> Result<(), Error> {
    check_can_edit(caller, target)?;

    match (is_super_admin(target), new_role.contains(&Capability::SuperAdmin)) {
        (false, true) => return Err(forbidden("Cannot assign Super Admin role")),
        (true, false) => return Err(forbidden("Cannot remove Super Admin role")),
        _ => {}
    }
    if is_super_admin(caller) {
        return Ok(());
    }
    match (is_admin(target), new_role.contains(&Capability::Admin)) {
        (false, true) => Err(forbidden("Only Super Admin can assign Admin role")),
        (true, false) => Err(forbidden("Only Super Admin can remove Admin role")),
        _ => Ok(()),
    }
}

/// Checks that the caller may delete the target.
pub(crate) fn check_can_delete(caller: &User, target: &User) -> Result<(), Error> {
    check_can_manage_users(caller)?;
    if caller.id == target.id {
        Err(forbidden("You cannot delete your own account"))
    } else if is_super_admin(target) {
        Err(forbidden("Cannot delete the Super Admin user"))
    } else if is_admin(target) && !is_super_admin(caller) {
        Err(forbidden("Only Super Admin can delete an Admin user"))
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    const NOT_ADMIN: Result<(), &str> = Err("Insufficient permissions");
    const EDIT_ADMIN: Result<(), &str> = Err("Only Super Admin can edit an Admin user");
    const EDIT_SUPER: Result<(), &str> = Err("Only Super Admin can edit a Super Admin user");
    const DELETE_SELF: Result<(), &str> = Err("You cannot delete your own account");
    const DELETE_ADMIN: Result<(), &str> = Err("Only Super Admin can delete an Admin user");
    const DELETE_SUPER: Result<(), &str> = Err("Cannot delete the Super Admin user");
    const ASSIGN_ADMIN: Result<(), &str> = Err("Only Super Admin can assign Admin role");
    const REMOVE_ADMIN: Result<(), &str> = Err("Only Super Admin can remove Admin role");
    const ASSIGN_SUPER: Result<(), &str> = Err("Cannot assign Super Admin role");
    const REMOVE_SUPER: Result<(), &str> = Err("Cannot remove Super Admin role");

    const USER: &[Capability] = &[];
    const ADMIN: &[Capability] = &[Capability::Admin];
    const SUPER: &[Capability] = &[Capability::SuperAdmin];
    const ADMIN_AND_SUPER: &[Capability] = &[Capability::Admin, Capability::SuperAdmin];

    fn user(id: u64, role: &[Capability]) -> User {
        User::fake(id, "alice", "hash", "alice@example.com", role.iter().copied().collect())
    }

    /// Asserts that a rule gave exactly `expected`, as shown to the user.
    #[track_caller]
    fn assert_outcome(result: Result<(), Error>, expected: Result<(), &str>, case: &str) {
        if let Err(e) = &result {
            assert!(matches!(e, Error::Forbidden(_)), "{case}: {e:?}");
        }
        assert_eq!(result.map_err(|e| e.to_string()), expected.map_err(ToOwned::to_owned), "{case}");
    }

    #[test]
    fn only_admins_can_manage_users() {
        for (role, expected) in [(USER, NOT_ADMIN), (ADMIN, Ok(())), (SUPER, Ok(()))] {
            assert_outcome(check_can_manage_users(&user(1, role)), expected, &format!("{role:?}"));
        }
    }

    #[test]
    fn edit_and_delete_cover_every_caller_and_target() {
        // (caller, target, edit, delete)
        let others = [
            (USER, USER, NOT_ADMIN, NOT_ADMIN),
            (USER, ADMIN, NOT_ADMIN, NOT_ADMIN),
            (USER, SUPER, NOT_ADMIN, NOT_ADMIN),
            (ADMIN, USER, Ok(()), Ok(())),
            (ADMIN, ADMIN, EDIT_ADMIN, DELETE_ADMIN),
            (ADMIN, SUPER, EDIT_SUPER, DELETE_SUPER),
            (SUPER, USER, Ok(()), Ok(())),
            (SUPER, ADMIN, Ok(()), Ok(())),
            (SUPER, SUPER, Ok(()), DELETE_SUPER),
        ];
        for (caller, target, edit, delete) in others {
            let case = format!("{caller:?} acting on another {target:?}");
            let (caller, target) = (user(1, caller), user(2, target));
            assert_outcome(check_can_edit(&caller, &target), edit, &case);
            assert_outcome(check_can_delete(&caller, &target), delete, &case);
        }

        // (caller, edit, delete)
        let themselves = [(USER, NOT_ADMIN, NOT_ADMIN), (ADMIN, Ok(()), DELETE_SELF), (SUPER, Ok(()), DELETE_SELF)];
        for (role, edit, delete) in themselves {
            let case = format!("{role:?} acting on themselves");
            let caller = user(1, role);
            assert_outcome(check_can_edit(&caller, &caller), edit, &case);
            assert_outcome(check_can_delete(&caller, &caller), delete, &case);
        }
    }

    #[test]
    fn update_covers_every_caller_target_and_new_role() {
        // (caller, target, saved as User, as Admin, as Super Admin)
        let others = [
            (USER, USER, NOT_ADMIN, NOT_ADMIN, NOT_ADMIN),
            (USER, ADMIN, NOT_ADMIN, NOT_ADMIN, NOT_ADMIN),
            (USER, SUPER, NOT_ADMIN, NOT_ADMIN, NOT_ADMIN),
            (ADMIN, USER, Ok(()), ASSIGN_ADMIN, ASSIGN_SUPER),
            (ADMIN, ADMIN, EDIT_ADMIN, EDIT_ADMIN, EDIT_ADMIN),
            (ADMIN, SUPER, EDIT_SUPER, EDIT_SUPER, EDIT_SUPER),
            (SUPER, USER, Ok(()), Ok(()), ASSIGN_SUPER),
            (SUPER, ADMIN, Ok(()), Ok(()), ASSIGN_SUPER),
            (SUPER, SUPER, REMOVE_SUPER, REMOVE_SUPER, Ok(())),
        ];
        // (caller, saved as User, as Admin, as Super Admin)
        let themselves = [
            (USER, NOT_ADMIN, NOT_ADMIN, NOT_ADMIN),
            (ADMIN, REMOVE_ADMIN, Ok(()), ASSIGN_SUPER),
            (SUPER, REMOVE_SUPER, REMOVE_SUPER, Ok(())),
        ];
        let others = others.map(|(caller, target, u, a, s)| (user(1, caller), user(2, target), [u, a, s]));
        let themselves = themselves.map(|(role, u, a, s)| (user(1, role), user(1, role), [u, a, s]));

        for (caller, target, [as_user, as_admin, as_super]) in others.into_iter().chain(themselves) {
            for (new_role, expected) in [
                (USER, as_user),
                (ADMIN, as_admin),
                (SUPER, as_super),
                // Asking for Admin as well makes no difference.
                (ADMIN_AND_SUPER, as_super),
            ] {
                let case = format!(
                    "{:?} (id {}) saving {:?} (id {}) as {new_role:?}",
                    caller.capabilities, caller.id, target.capabilities, target.id
                );
                let new_role: HashSet<_> = new_role.iter().copied().collect();
                assert_outcome(check_can_update(&caller, &target, &new_role), expected, &case);
            }
        }
    }
}
