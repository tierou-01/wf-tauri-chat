// WF-CUSTOM: 资料名解析 Pinia store（display_name 兜底 uid；profile/updated 事件刷新） [M3-T22]
import { defineStore } from "pinia";
import { call } from "../lib/ipc";
import type { ProfileDto, ProfileUpdatedDto } from "../lib/dto";

interface ProfilesState {
  users: Record<string, ProfileDto>;
  groups: Record<string, ProfileDto>;
}

export const useProfilesStore = defineStore("profiles", {
  state: (): ProfilesState => ({
    users: {},
    groups: {},
  }),
  actions: {
    async load(ids: string[], kind: "user" | "group" = "user") {
      if (ids.length === 0) return;
      const profiles = await call<ProfileDto[]>("get_profile", { ids, kind });
      for (const profile of profiles) {
        if (profile.kind === "group") this.groups[profile.id] = profile;
        else this.users[profile.id] = profile;
      }
    },
    async refresh(ids: string[], kind: "user" | "group" = "user") {
      if (ids.length === 0) return;
      const profiles = await call<ProfileDto[]>("refresh_profile", { ids, kind });
      for (const profile of profiles) {
        if (profile.kind === "group") this.groups[profile.id] = profile;
        else this.users[profile.id] = profile;
      }
    },
    handleUpdated(payload: ProfileUpdatedDto) {
      // 事件只带 ids；从本地缓存重读（不触网）。
      void this.load(payload.ids, payload.kind === "group" ? "group" : "user");
    },
    displayName(convType: number, target: string): string {
      if (convType === 0) {
        return this.users[target]?.display_name_or_id || target;
      }
      return this.groups[target]?.display_name_or_id || target;
    },
  },
});
