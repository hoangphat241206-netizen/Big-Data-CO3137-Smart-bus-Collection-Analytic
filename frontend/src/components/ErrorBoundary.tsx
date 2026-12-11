import React from 'react';

interface ErrorBoundaryProps {
  children: React.ReactNode;
}

interface ErrorBoundaryState {
  hasError: boolean;
  message: string;
}

/** Bắt lỗi render của từng trang con để tránh trắng toàn bộ màn hình ứng dụng. */
export class ErrorBoundary extends React.Component<ErrorBoundaryProps, ErrorBoundaryState> {
  constructor(props: ErrorBoundaryProps) {
    super(props);
    this.state = { hasError: false, message: '' };
  }

  static getDerivedStateFromError(error: Error): ErrorBoundaryState {
    return { hasError: true, message: error?.message || 'Lỗi hiển thị giao diện' };
  }

  override componentDidCatch(error: Error) {
    console.error('[DEBUG - ErrorBoundary]:', error);
  }

  override render() {
    if (this.state.hasError) {
      return (
        <div className="bento-card p-6 text-center" data-component="ErrorBoundary">
          <p className="text-[14px] font-semibold text-[#0F172A]">
            Không thể hiển thị nội dung trang này
          </p>
          <p className="mt-1 text-[12.5px] text-[#64748B]">{this.state.message}</p>
          <button
            type="button"
            onClick={() => this.setState({ hasError: false, message: '' })}
            className="mt-4 rounded-lg bg-[#2B6FF4] px-4 py-1.5 text-[12.5px] font-semibold text-white hover:bg-[#1E5CD8]"
          >
            Thử lại
          </button>
        </div>
      );
    }
    return this.props.children;
  }
}
