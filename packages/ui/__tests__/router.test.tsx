import { describe, expect, it } from "vitest";
import { render, screen } from "@testing-library/react";
import { useBlocker, useLocation } from "react-router";
import { PartonRouter } from "../src/managers/base";
import { WithParton } from "../src/testing";

/** Needs a data router: `useBlocker` throws inside a plain `<MemoryRouter>`. */
function Guarded() {
  const blocker = useBlocker(false);
  return (
    <p>
      {useLocation().pathname} {blocker.state}
    </p>
  );
}

describe("PartonRouter", () => {
  it("is a data router, so useBlocker works (browser and memory)", async () => {
    window.history.replaceState(null, "", "/app/here");
    const { unmount } = render(
      <PartonRouter basename="/app">
        <Guarded />
      </PartonRouter>,
    );
    expect(await screen.findByText("/here unblocked")).toBeInTheDocument();
    unmount();

    render(
      <WithParton path="/there">
        <Guarded />
      </WithParton>,
    );
    expect(await screen.findByText("/there unblocked")).toBeInTheDocument();
  });

  it("keeps the router across renders and shows the new children", async () => {
    const { rerender } = render(
      <PartonRouter initialPath="/x">
        <b>first</b>
      </PartonRouter>,
    );
    await screen.findByText("first");
    rerender(
      <PartonRouter initialPath="/x">
        <b>second</b>
      </PartonRouter>,
    );
    expect(await screen.findByText("second")).toBeInTheDocument();
  });
});
