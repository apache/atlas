/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */


/**
 * Unit tests for muiComponents exports
 */

import React from 'react'
import { render, screen, fireEvent, act, createEvent, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { samePageLinkNavigation } from '@utils/Muiutils'
import {
	CustomButton,
	LightTooltip,
	OverflowTooltip,
	LinkTab,
	Accordion,
	AccordionSummary,
	AccordionDetails
} from '../muiComponents'

jest.mock('@utils/Muiutils', () => ({
	samePageLinkNavigation: jest.fn(() => true)
}))

const mockedSamePageLinkNavigation = jest.mocked(samePageLinkNavigation)

describe('muiComponents', () => {
	it('renders CustomButton with outlined variant', () => {
		const onClick = jest.fn()
		render(
			<CustomButton variant="outlined" color="primary" onClick={onClick}>
				Click
			</CustomButton>
		)

		fireEvent.click(screen.getByText('Click'))
		expect(onClick).toHaveBeenCalled()
	})

	it('renders CustomButton without outlined variant', () => {
		render(
			<CustomButton variant="contained" color="primary" onClick={() => {}}>
				Save
			</CustomButton>
		)

		expect(screen.getByText('Save')).toBeTruthy()
	})

	it('renders LightTooltip children', () => {
		render(
			<LightTooltip title="tip">
				<span>Tooltip Child</span>
			</LightTooltip>
		)

		expect(screen.getByText('Tooltip Child')).toBeTruthy()
	})

	describe('OverflowTooltip', () => {
		let triggerResize: ResizeObserverCallback | undefined
		const mockDisconnect = jest.fn()
		const mockObserve = jest.fn()
		const originalResizeObserver = global.ResizeObserver

		beforeAll(() => {
			global.ResizeObserver = class {
				constructor(callback: ResizeObserverCallback) {
					triggerResize = callback
				}
				observe = mockObserve
				unobserve = jest.fn()
				disconnect = mockDisconnect
			} as unknown as typeof ResizeObserver
		})

		beforeEach(() => {
			mockDisconnect.mockClear()
			mockObserve.mockClear()
		})

		afterAll(() => {
			global.ResizeObserver = originalResizeObserver
		})

		it('renders OverflowTooltip children', () => {
			render(
				<OverflowTooltip title="overflow tip">
					<span>Overflow Child</span>
				</OverflowTooltip>
			)
			expect(screen.getByText('Overflow Child')).toBeTruthy()
		})

		it('disables tooltip when not overflowed', async () => {
			render(
				<OverflowTooltip title="overflow tip">
					<span data-testid="short-text">Short</span>
				</OverflowTooltip>
			)
			const inner = screen.getByTestId('short-text')
			const wrapper = inner.parentElement!

			const mockNoOverflow = (el: HTMLElement) => {
				Object.defineProperty(el, 'scrollWidth', { configurable: true, value: 100 })
				Object.defineProperty(el, 'clientWidth', { configurable: true, value: 100 })
				el.getBoundingClientRect = jest.fn(() => ({ width: 100 } as DOMRect))
			}
			mockNoOverflow(wrapper)
			mockNoOverflow(inner)
			
			fireEvent.mouseEnter(wrapper)
			fireEvent.mouseOver(wrapper)
			
			// Tooltip should not be in the document
			expect(screen.queryByText('overflow tip')).not.toBeInTheDocument()
		})

		it('enables tooltip on first hover when overflow occurs', async () => {
			render(
				<OverflowTooltip title="overflow tip">
					<span data-testid="resize-text">Will be long</span>
				</OverflowTooltip>
			)
			const span = screen.getByTestId('resize-text').parentElement!
			
			// Mock overflow condition
			Object.defineProperty(span, 'scrollWidth', { configurable: true, value: 200 })
			Object.defineProperty(span, 'clientWidth', { configurable: true, value: 100 })
			
			fireEvent.mouseEnter(span)
			fireEvent.mouseOver(span)
			
			// Tooltip should appear
			expect(await screen.findByText('overflow tip')).toBeInTheDocument()
		})

		it('enables tooltip when inner child overflows but wrapper does not (Latest Entities layout)', async () => {
			render(
				<OverflowTooltip title="full entity name">
					<span
						data-testid="inner-text"
						className="latest-entities-entity-name"
					>
						Very long inner text
					</span>
				</OverflowTooltip>
			)
			const wrapper = screen.getByTestId('inner-text').parentElement!
			const inner = screen.getByTestId('inner-text')

			Object.defineProperty(wrapper, 'scrollWidth', { configurable: true, value: 80 })
			Object.defineProperty(wrapper, 'clientWidth', { configurable: true, value: 80 })
			wrapper.getBoundingClientRect = jest.fn(() => ({ width: 80 } as DOMRect))

			Object.defineProperty(inner, 'scrollWidth', { configurable: true, value: 240 })
			Object.defineProperty(inner, 'clientWidth', { configurable: true, value: 80 })
			inner.getBoundingClientRect = jest.fn(() => ({ width: 80 } as DOMRect))

			fireEvent.mouseEnter(wrapper)
			fireEvent.mouseOver(wrapper)

			expect(await screen.findByText('full entity name')).toBeInTheDocument()
		})

		it('enables tooltip for subpixel overflow where clientWidth matches scrollWidth', async () => {
			render(
				<OverflowTooltip title="subpixel tip">
					<span data-testid="subpixel-text">Subpixel</span>
				</OverflowTooltip>
			)
			const span = screen.getByTestId('subpixel-text').parentElement!

			// Mock subpixel overflow condition (scrollWidth matches clientWidth, but rect is smaller)
			Object.defineProperty(span, 'scrollWidth', { configurable: true, value: 100 })
			Object.defineProperty(span, 'clientWidth', { configurable: true, value: 100 })
			span.getBoundingClientRect = jest.fn(() => ({ width: 99.5 } as DOMRect))

			// Trigger hover to fire the onMouseEnter checkOverflow logic
			fireEvent.mouseEnter(span)
			fireEvent.mouseOver(span)

			expect(await screen.findByText('subpixel tip')).toBeInTheDocument()
		})

		it('disconnects ResizeObserver on unmount', () => {
			const { unmount } = render(
				<OverflowTooltip title="tip">
					<span>Text</span>
				</OverflowTooltip>
			)
			expect(mockObserve).toHaveBeenCalled()
			unmount()
			expect(mockDisconnect).toHaveBeenCalled()
		})

		it('applies wrapperClassName to the wrapper', () => {
			render(
				<OverflowTooltip title="tip" wrapperClassName="custom-wrapper-class">
					<span data-testid="child-text">Text</span>
				</OverflowTooltip>
			)
			const wrapper = screen.getByTestId('child-text').parentElement
			expect(wrapper).toHaveClass('custom-wrapper-class')
		})

		it('shows updated title on hover after title prop changes', async () => {
			const { rerender } = render(
				<OverflowTooltip title="initial tip">
					<span data-testid="title-change">Text</span>
				</OverflowTooltip>
			)
			
			const span = screen.getByTestId('title-change').parentElement!
			Object.defineProperty(span, 'scrollWidth', { configurable: true, value: 200 })
			Object.defineProperty(span, 'clientWidth', { configurable: true, value: 100 })
			
			rerender(
				<OverflowTooltip title="new tip">
					<span data-testid="title-change">Text</span>
				</OverflowTooltip>
			)
			
			fireEvent.mouseEnter(span)
			fireEvent.mouseOver(span)
			expect(await screen.findByText('new tip')).toBeInTheDocument()
		})

		it('closes tooltip on mouse leave', async () => {
			jest.useFakeTimers()
			render(
				<OverflowTooltip title="overflow tip">
					<span data-testid="leave-text">Long enough</span>
				</OverflowTooltip>
			)
			const inner = screen.getByTestId('leave-text')
			const wrapper = inner.parentElement!
			Object.defineProperty(wrapper, 'scrollWidth', { configurable: true, value: 200 })
			Object.defineProperty(wrapper, 'clientWidth', { configurable: true, value: 100 })
			Object.defineProperty(inner, 'scrollWidth', { configurable: true, value: 200 })
			Object.defineProperty(inner, 'clientWidth', { configurable: true, value: 100 })

			fireEvent.mouseEnter(wrapper)
			expect(await screen.findByText('overflow tip')).toBeInTheDocument()

			fireEvent.mouseLeave(wrapper)
			act(() => {
				jest.advanceTimersByTime(300)
			})
			await waitFor(() => {
				expect(screen.queryByText('overflow tip')).not.toBeInTheDocument()
			})
			jest.useRealTimers()
		})
	})

	it('prevents default navigation in LinkTab when same-page link is detected', () => {
		mockedSamePageLinkNavigation.mockReturnValue(true)
		render(<LinkTab label="Tab" href="#section" selected={true} />)

		const tab = screen.getByRole('tab', { name: 'Tab' })
		const clickEvent = createEvent.click(tab)
		fireEvent(tab, clickEvent)

		expect(mockedSamePageLinkNavigation).toHaveBeenCalled()
		expect(clickEvent.defaultPrevented).toBe(true)
	})

	it('does not prevent default in LinkTab when navigation is external', () => {
		mockedSamePageLinkNavigation.mockReturnValue(false)
		render(<LinkTab label="Other" href="https://example.com" selected={false} />)

		const tab = screen.getByRole('tab', { name: 'Other' })
		fireEvent.click(tab)
		expect(mockedSamePageLinkNavigation).toHaveBeenCalled()
	})

	it('renders Accordion components', () => {
		render(
			<Accordion>
				<AccordionSummary>Summary</AccordionSummary>
				<AccordionDetails>Details</AccordionDetails>
			</Accordion>
		)

		expect(screen.getByText('Summary')).toBeTruthy()
		expect(screen.getByText('Details')).toBeTruthy()
	})
})
