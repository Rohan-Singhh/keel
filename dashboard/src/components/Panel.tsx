// A titled panel: the one container on the page. Header (title, optional
// meta on the right), then the body.

import type { ReactNode, Ref } from "react";

interface Props {
  id: string; // used for the heading id; the section is labelled by it
  title: ReactNode;
  meta?: ReactNode;
  className?: string;
  children: ReactNode;
  headingRef?: Ref<HTMLHeadingElement>;
}

export function Panel({ id, title, meta, className, children, headingRef }: Props) {
  return (
    <section className={`panel ${className ?? ""}`} aria-labelledby={`${id}-title`}>
      <header className="panel-head">
        <h2 id={`${id}-title`} ref={headingRef} tabIndex={headingRef ? -1 : undefined}>
          {title}
        </h2>
        {meta !== undefined ? <div className="panel-meta">{meta}</div> : null}
      </header>
      {children}
    </section>
  );
}
