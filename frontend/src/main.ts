import { createApp } from 'vue'
// Bundled, so a notebook reads the same offline and asks nobody else for a font.
import '@fontsource-variable/geologica/wght.css'
import '@fontsource-variable/jetbrains-mono/wght.css'
import './style.css'
import App from './App.vue'
import router from './router'

createApp(App).use(router).mount('#app')
