import ssl


def trusting(ca: str | None = None) -> ssl.SSLContext:
    """Checks chain, dates and host name against one authority's file, or those of the system. Authorities of companies
    are often older than the rule that they state what their key is for, which Python would refuse them for."""
    context = ssl.create_default_context(cafile=ca)
    context.verify_flags &= ~ssl.VERIFY_X509_STRICT
    return context
