import { defineUserConfig, PageHeader } from 'vuepress'
import { viteBundler } from '@vuepress/bundler-vite'
import { defaultTheme } from '@vuepress/theme-default'
import { path } from '@vuepress/utils'

import { registerComponentsPlugin } from '@vuepress/plugin-register-components'

function htmlDecode(input: string): string {
  return input.replace("&#39;", "'").replace("&amp;", "&").replace("&quot;", '"')
}

function fixPageHeader(header: PageHeader) {
  header.title = htmlDecode(header.title)
  header.children.forEach(child => fixPageHeader(child))
}

export default defineUserConfig({
  lang: 'en-GB',
  title: 'Mail Backup',
  description: "Automatically backup your JMAP mailboxes to a local git repository.",

  head: [
    ['meta', { name: "description", content: "Automatically backup your Fastmail and JMAP mailboxes to a local git repository with daily snapshots." }],
    ['link', { rel: 'icon', href: '/logo.svg', type: 'image/svg+xml' }],
    ['link', { rel: 'icon', href: '/favicon.ico', sizes: 'any' }],
  ],

  // The theme helper imports a VuePress `@temp` module, which only resolves when
  // it is bundled into the SSR build rather than loaded from node_modules.
  bundler: viteBundler({ viteOptions: { ssr: { noExternal: ['@vuepress/theme-helper'] } } }),

  extendsPage(page, app) {
    const fixedHeaders = page.headers || []
    fixedHeaders.forEach(header => fixPageHeader(header))

    page.headers = fixedHeaders;
  },

  theme: defaultTheme({
    logo: '/logo.svg',

    socialLinks: [
      { icon: "github", link: "https://github.com/SierraSoftworks/mail-backup" },
    ],

    editLink: {
      pattern: "https://github.com/SierraSoftworks/mail-backup/edit/main/docs/:path",
      text: "Edit this page on GitHub",
    },

    nav: [
      {
        text: "Getting Started",
        link: "/guide/README.md",
      },
      {
        text: "Advanced",
        items: [
          { link: '/advanced/filters.md' },
          { link: '/advanced/storage-layout.md' }
        ]
      },
      {
        text: "Reference",
        items: [
          { link: '/reference/config.md' },
          { link: '/reference/cli.md' }
        ]
      },
      {
        text: "Report an Issue",
        link: "https://github.com/SierraSoftworks/mail-backup/issues/new",
        target: "_blank"
      }
    ],

    sidebar: {
      '/': [
        {
          text: "Getting Started",
          items: [
            { link: '/guide/README.md' },
            { link: '/guide/daemon.md' },
            { link: '/guide/restore.md' },
            { link: '/guide/telemetry.md' }
          ]
        },
        {
          text: "Reference",
          items: [
            { link: '/reference/config.md' },
            { link: '/reference/cli.md' }
          ]
        },
        {
          text: "Advanced",
          items: [
            { link: '/advanced/filters.md' },
            { link: '/advanced/storage-layout.md' }
          ]
        }
      ],
    }
  }),

  plugins: [
    registerComponentsPlugin({
      componentsDir: path.resolve(__dirname, './components'),
    })
  ]
})
