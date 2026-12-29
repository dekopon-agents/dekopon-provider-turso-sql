@id("prompt-notes")
permit(principal, action == Dekopon::Action::"agent.prompt",
       resource == Dekopon::Agent::"notes")
when { context.via == "gateway" && context.agent == "notes"
    && [Dekopon::Principal::"one", Dekopon::Principal::"two",
        Dekopon::Principal::"guest", Dekopon::Principal::"room"].contains(principal) };

@id("personal-in-dms")
permit(principal, action == Dekopon::Action::"turso.exec",
       resource == Dekopon::Provider::"turso")
when { context.via == "gateway" && context.agent == "notes"
    && context has conversation && context.conversation.kind == "directMessage"
    && [Dekopon::Principal::"one", Dekopon::Principal::"two",
        Dekopon::Principal::"guest"].contains(principal) };

@id("channel-speakers-and-space")
permit(principal, action == Dekopon::Action::"turso.channel-exec",
       resource == Dekopon::Provider::"turso")
when { context.via == "gateway" && context.agent == "notes"
    && [Dekopon::Principal::"one", Dekopon::Principal::"two",
        Dekopon::Principal::"room"].contains(principal) };

@id("team-editors")
permit(principal, action == Dekopon::Action::"turso.team-exec",
       resource == Dekopon::Provider::"turso")
when { context.via == "gateway" && context.agent == "notes"
    && [Dekopon::Principal::"one", Dekopon::Principal::"two"].contains(principal) };
