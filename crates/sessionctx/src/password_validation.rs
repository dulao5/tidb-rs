//! go-file: pkg/util/password-validation/password_validation.go
//!
//! Password strength and policy validation helpers (block D00.3, on-demand for D08.9 `MISC3a`
//! `VALIDATE_PASSWORD_STRENGTH`).

use tidb_base::Error;
use tidb_base::gofmt::Arg;
use tidb_base::gostd;
use tidb_parser::auth::UserIdentity;

use crate::variable::error::ErrNotValidPassword;
use crate::variable::names::{
    ValidatePasswordCheckUserName, ValidatePasswordDictionary, ValidatePasswordLength,
    ValidatePasswordMixedCaseCount, ValidatePasswordNumberCount, ValidatePasswordPolicy,
    ValidatePasswordSpecialCharCount,
};
use crate::variable::session::SessionVars;
use crate::variable::varsutil::tidb_opt_on;

const MAX_PWD_VALIDATION_LENGTH: usize = 100;
const MIN_PWD_VALIDATION_LENGTH: usize = 4;

// glue: byte-slice substring check (Go bytes.Contains)
fn bytes_contains(haystack: &[u8], needle: &[u8]) -> bool {
    if needle.is_empty() {
        return true;
    }
    haystack.windows(needle.len()).any(|w| w == needle)
}

/// Go `strings.ToLower` over arbitrary bytes (invalid UTF-8 bytes decode as `U+FFFD`).
// glue: Go strings.ToLower over arbitrary byte slice
fn go_to_lower_bytes(s: &[u8]) -> String {
    gostd::runes(s).map(gostd::to_lower_rune).collect()
}

/// `ValidateDictionaryPassword` checks if the password contains words in the dictionary.
// go: ValidateDictionaryPassword L2 (takes get_global_sys_var closure so both SessionVars and ExprSessionVars can call it)
pub fn validate_dictionary_password<F>(pwd: &[u8], get_global: F) -> Result<bool, Error>
where
    F: Fn(&str) -> Result<String, Error>,
{
    let dictionary = get_global(ValidatePasswordDictionary)?;
    let pwd_lower = go_to_lower_bytes(pwd);
    for word in dictionary.split(';') {
        if word.len() >= MIN_PWD_VALIDATION_LENGTH && word.len() <= MAX_PWD_VALIDATION_LENGTH {
            let word_lower = go_to_lower_bytes(word.as_bytes());
            if pwd_lower.contains(&word_lower) {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

/// `ValidateUserNameInPassword` checks whether the password contains the current user name
/// or its byte-reversed form.
// go: ValidateUserNameInPassword L2 (takes get_global_sys_var closure)
pub fn validate_user_name_in_password<F>(
    pwd: &[u8],
    current_user: Option<&UserIdentity>,
    get_global: F,
) -> Result<String, Error>
where
    F: Fn(&str) -> Result<String, Error>,
{
    let check_user_name = get_global(ValidatePasswordCheckUserName)?;
    if let Some(user) = current_user
        && tidb_opt_on(&check_user_name)
    {
        for username in [&user.auth_username, &user.username] {
            let username_bytes = username.as_bytes();
            if username_bytes.is_empty() {
                continue;
            }
            if bytes_contains(pwd, username_bytes) {
                return Ok("Password Contains User Name".to_owned());
            }
            let reversed: Vec<u8> = username_bytes.iter().rev().copied().collect();
            if bytes_contains(pwd, &reversed) {
                return Ok("Password Contains Reversed User Name".to_owned());
            }
        }
    }
    Ok(String::new())
}

/// `ValidatePasswordLowPolicy` checks whether `pwd` satisfies the LOW password policy.
// go: ValidatePasswordLowPolicy L2 (takes get_global_sys_var closure)
pub fn validate_password_low_policy<F>(pwd: &[u8], get_global: F) -> Result<String, Error>
where
    F: Fn(&str) -> Result<String, Error>,
{
    let validate_length_str = get_global(ValidatePasswordLength)?;
    let validate_length: i64 = validate_length_str.parse().map_err(|e| {
        Error::plain(format!(
            "strconv.ParseInt: parsing {validate_length_str:?}: {e}"
        ))
    })?;
    if (gostd::rune_count(pwd) as i64) < validate_length {
        return Ok(format!("Require Password Length: {validate_length}"));
    }
    Ok(String::new())
}

/// `ValidatePasswordMediumPolicy` checks whether `pwd` satisfies the MEDIUM password policy.
// go: ValidatePasswordMediumPolicy L2 (takes get_global_sys_var closure)
pub fn validate_password_medium_policy<F>(pwd: &[u8], get_global: F) -> Result<String, Error>
where
    F: Fn(&str) -> Result<String, Error>,
{
    let mut lower_case_count: i64 = 0;
    let mut upper_case_count: i64 = 0;
    let mut number_count: i64 = 0;
    let mut special_char_count: i64 = 0;
    for r in gostd::runes(pwd) {
        if gostd::is_upper(r) {
            upper_case_count += 1;
        } else if gostd::is_lower(r) {
            lower_case_count += 1;
        } else if gostd::is_digit(r) {
            number_count += 1;
        } else {
            special_char_count += 1;
        }
    }
    let mixed_case_count_str = get_global(ValidatePasswordMixedCaseCount)?;
    let mixed_case_count: i64 = mixed_case_count_str.parse().map_err(|e| {
        Error::plain(format!(
            "strconv.ParseInt: parsing {mixed_case_count_str:?}: {e}"
        ))
    })?;
    if lower_case_count < mixed_case_count {
        return Ok(format!(
            "Require Password Lowercase Count: {mixed_case_count}"
        ));
    }
    if upper_case_count < mixed_case_count {
        return Ok(format!(
            "Require Password Uppercase Count: {mixed_case_count}"
        ));
    }
    let require_number_count_str = get_global(ValidatePasswordNumberCount)?;
    let require_number_count: i64 = require_number_count_str.parse().map_err(|e| {
        Error::plain(format!(
            "strconv.ParseInt: parsing {require_number_count_str:?}: {e}"
        ))
    })?;
    if number_count < require_number_count {
        return Ok(format!(
            "Require Password Digit Count: {require_number_count}"
        ));
    }
    let require_special_char_count_str = get_global(ValidatePasswordSpecialCharCount)?;
    let require_special_char_count: i64 = require_special_char_count_str.parse().map_err(|e| {
        Error::plain(format!(
            "strconv.ParseInt: parsing {require_special_char_count_str:?}: {e}"
        ))
    })?;
    if special_char_count < require_special_char_count {
        return Ok(format!(
            "Require Password Non-alphanumeric Count: {require_special_char_count}"
        ));
    }
    Ok(String::new())
}

/// `ValidatePassword` checks whether `pwd` satisfies the configured password policy.
// go: ValidatePassword L1
pub fn validate_password(session_vars: &SessionVars, pwd: &str) -> Result<(), Error> {
    let get_global = |name: &str| session_vars.global_vars_accessor.get_global_sys_var(name);
    let validate_policy = get_global(ValidatePasswordPolicy)?;
    let warn =
        validate_user_name_in_password(pwd.as_bytes(), session_vars.user.as_ref(), get_global)?;
    if !warn.is_empty() {
        return Err(ErrNotValidPassword.gen_with_stack_by_args(vec![Arg::from(warn)]));
    }
    let warn = validate_password_low_policy(pwd.as_bytes(), get_global)?;
    if !warn.is_empty() {
        return Err(ErrNotValidPassword.gen_with_stack_by_args(vec![Arg::from(warn)]));
    }
    if validate_policy == "LOW" {
        return Ok(());
    }
    let warn = validate_password_medium_policy(pwd.as_bytes(), get_global)?;
    if !warn.is_empty() {
        return Err(ErrNotValidPassword.gen_with_stack_by_args(vec![Arg::from(warn)]));
    }
    if validate_policy == "MEDIUM" {
        return Ok(());
    }
    if !validate_dictionary_password(pwd.as_bytes(), get_global)? {
        return Err(ErrNotValidPassword
            .gen_with_stack_by_args(vec![Arg::from("Password contains word in the dictionary")]));
    }
    Ok(())
}
