<!-- The logo: an S of three layers, the middle one in the brand blue. The outer two take the text's
color. This is the small cut, with heavier strokes, for 32px and under. -->
<template>
  <svg class="strata-mark" viewBox="0 0 32 32" aria-hidden="true">
    <path
      stroke="currentColor"
      d="M24.5 7H11.5A4.5 4.5 0 0 0 11.5 16M20.5 16A4.5 4.5 0 0 1 20.5 25H7.5"
    />
    <path stroke="var(--brand)" d="M11.5 16H20.5" />
  </svg>
</template>

<style scoped>
.strata-mark {
  width: 1.4em;
  height: 1.4em;
  flex-shrink: 0;
  fill: none;
  stroke-width: 3.8;
  stroke-linecap: round;
  stroke-linejoin: round;
}
</style>
