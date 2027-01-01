# Publish linkedflow.dev

## Preview the public files

From the repository root, package a fresh directory and serve it on loopback.

```sh
preview=$(mktemp -d) &&
sh scripts/package-site.sh "$preview/site" &&
python3 -m http.server 8000 --bind 127.0.0.1 --directory "$preview/site"
```

Open the [home page](http://127.0.0.1:8000/) and [tour](http://127.0.0.1:8000/tour.html).
Check the links and fonts. Publish only the generated `site` directory. Everything in it
will be public, even when the source repository is private.

The site has no build step or third-party requests. The [packaging script](../scripts/package-site.sh)
lists each file that goes public, including the fonts and their licenses. Add new assets
there explicitly. Each page's content security policy runs only scripts from `docs/assets`,
so an inline one is blocked. Keep the social preview at `docs/assets/share.png` in sync with the headline.

When moving repositories, keep the listed files, packaging script and
[workflow](../.github/workflows/pages.yml) at the same paths on `main`. A website-only
repository needs just those files. The quickstart assumes readers already have a checkout
of the engine. Once the engine is public, add a source link there and check it in a
signed-out browser. Use the website repository's owner for `OWNER` below.

## GitHub Pages with Cloudflare DNS

1. Check [Pages availability](https://docs.github.com/en/pages/getting-started-with-github-pages/about-github-pages).
   Under the owner's **Settings → Pages**, [verify linkedflow.dev](https://docs.github.com/en/pages/configuring-a-custom-domain-for-your-github-pages-site/verifying-your-custom-domain-for-github-pages).
   Keep the verification TXT record in Cloudflare.
2. In the repository's **Settings → Pages**, select [GitHub Actions](https://docs.github.com/en/pages/getting-started-with-github-pages/using-custom-workflows-with-github-pages)
   and save `linkedflow.dev` as the custom domain before pointing DNS at GitHub.
   Restrict the `github-pages` environment to the `main` branch under **Settings → Environments**.
3. Under **Actions → Publish linkedflow.dev → Run workflow**, select `main`.
   Repeat this step for each release. Pushing a commit never runs the deployment.
4. In Cloudflare set these [GitHub Pages records](https://docs.github.com/en/pages/configuring-a-custom-domain-for-your-github-pages-site/managing-a-custom-domain-for-your-github-pages-site)
   to [DNS only](https://developers.cloudflare.com/dns/proxy-status/).
   Create four `A` records at `@` pointing to `185.199.108.153`, `185.199.109.153`,
   `185.199.110.153` and `185.199.111.153`. Set `www` to a `CNAME` for `OWNER.github.io`.
5. Once GitHub issues the certificate, enable **Enforce HTTPS**. Check that
   `https://www.linkedflow.dev/tour.html` redirects to `https://linkedflow.dev/tour.html`.
6. The domain sends no mail. Keep the `TXT` records that say so, `v=spf1 -all` at `@`,
   `v=DMARC1; p=reject; sp=reject; adkim=s; aspf=s` at `_dmarc` and `v=DKIM1; p=` at `*._domainkey`.
   Keep the `CAA` record for `letsencrypt.org`, which issues GitHub's certificates, and DNSSEC on.

## Cloudflare Pages

If the private repository's plan excludes GitHub Pages, skip the GitHub setup and DNS
records above. Use [Direct Upload](https://developers.cloudflare.com/pages/get-started/direct-upload/)
with the generated `site` directory. Add `linkedflow.dev` under the project's
[Custom domains](https://developers.cloudflare.com/pages/configuration/custom-domains/)
in the account that manages the zone. Follow Cloudflare's [www redirect guide](https://developers.cloudflare.com/pages/how-to/www-redirect/)
to preserve paths and query strings. Upload a fresh directory for each release.
