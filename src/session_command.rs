use async_trait::async_trait;
use clap::Parser;
use libunftp::options::{
    Reply, ReplyCode, SiteCommandContext, SiteCommandHandler, SiteCommandHelp,
};

use crate::auth::KafkaUser;
use crate::storage::MemStorage;

/// Parses a `SITE` command's argument string, split as a shell would, into `T`.
///
/// Returns the parsed arguments.
///
/// # Errors
/// Returns a `501` reply when the quotes are unbalanced or clap rejects the arguments.
/// clap's message spans several lines, so it is sent as a multi-line reply to keep
/// the control connection in step.
pub fn parse_arguments<T: Parser>(raw: &str) -> Result<T, Reply> {
    let Some(tokens) = shlex::split(raw) else {
        return Err(Reply::new(
            ReplyCode::ParameterSyntaxError,
            "Unbalanced quotes in arguments",
        ));
    };
    T::try_parse_from(tokens).map_err(|e| {
        let lines: Vec<String> = e.to_string().lines().map(str::to_string).collect();
        Reply::new_multiline(ReplyCode::ParameterSyntaxError, lines)
    })
}

/// Returns the logged-in user of the Session behind `context`.
///
/// # Errors
/// Returns a `530` reply when the client is not logged in.
pub fn logged_in_user(
    context: &SiteCommandContext<MemStorage, KafkaUser>,
) -> Result<&KafkaUser, Reply> {
    context
        .user()
        .ok_or_else(|| Reply::new(ReplyCode::NotLoggedIn, "Not logged in"))
}

/// Wraps a [`SiteCommandHandler`] so that clients that are not logged in are
/// refused with `530` before the handler runs.
#[derive(Debug)]
pub struct LoggedIn<H>(pub H);

#[async_trait]
impl<H: SiteCommandHandler<MemStorage, KafkaUser>> SiteCommandHandler<MemStorage, KafkaUser>
    for LoggedIn<H>
{
    async fn handle(&self, context: &SiteCommandContext<MemStorage, KafkaUser>) -> Reply {
        match logged_in_user(context) {
            Ok(_) => self.0.handle(context).await,
            Err(refusal) => refusal,
        }
    }

    fn help(&self) -> SiteCommandHelp {
        self.0.help()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{context, is_code, session_user};

    #[derive(Debug)]
    struct Echo;

    #[async_trait]
    impl SiteCommandHandler<MemStorage, KafkaUser> for Echo {
        fn help(&self) -> SiteCommandHelp {
            SiteCommandHelp::new("Reply with the username")
        }

        async fn handle(&self, _context: &SiteCommandContext<MemStorage, KafkaUser>) -> Reply {
            Reply::new(ReplyCode::CommandOkay, "echo")
        }
    }

    fn anonymous_context() -> SiteCommandContext<MemStorage, KafkaUser> {
        context("ECHO", "", None)
    }

    fn logged_in_context() -> SiteCommandContext<MemStorage, KafkaUser> {
        context("ECHO", "", Some(session_user("127.0.0.1:1", "topic")))
    }

    #[test]
    fn logged_in_user_refuses_a_client_that_is_not_logged_in() {
        let ctx = anonymous_context();
        let refusal = logged_in_user(&ctx).unwrap_err();
        assert!(is_code(&refusal, ReplyCode::NotLoggedIn));
    }

    #[test]
    fn logged_in_user_returns_the_logged_in_user() {
        let ctx = logged_in_context();
        assert_eq!(logged_in_user(&ctx).unwrap().username(), "alice");
    }

    #[tokio::test]
    async fn a_client_that_is_not_logged_in_is_refused() {
        let ctx = anonymous_context();
        let reply = LoggedIn(Echo).handle(&ctx).await;
        assert!(is_code(&reply, ReplyCode::NotLoggedIn));
    }

    #[tokio::test]
    async fn a_logged_in_client_reaches_the_command() {
        let ctx = logged_in_context();
        let reply = LoggedIn(Echo).handle(&ctx).await;
        assert!(is_code(&reply, ReplyCode::CommandOkay));
    }
}
