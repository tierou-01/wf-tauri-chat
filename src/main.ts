// WF-CUSTOM: Vue3 入口（Pinia 注册） [M3-T22]
import { createApp } from "vue";
import { createPinia } from "pinia";
import App from "./App.vue";

const app = createApp(App);
app.use(createPinia());
app.mount("#app");
