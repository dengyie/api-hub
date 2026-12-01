/*
Copyright (C) 2023-2026 QuantumNous

This program is free software: you can redistribute it and/or modify
it under the terms of the GNU Affero General Public License as
published by the Free Software Foundation, either version 3 of the
License, or (at your option) any later version.

This program is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
GNU Affero General Public License for more details.

You should have received a copy of the GNU Affero General Public License
along with this program. If not, see <https://www.gnu.org/licenses/>.

For commercial licensing, please contact support@quantumnous.com
*/
import { assert, describe, expect, test } from 'vitest'

import {
  buildSettingJSON,
  CHANNEL_FORM_DEFAULT_VALUES,
  channelFormSchema,
  transformChannelToFormDefaults,
  transformFormDataToUpdatePayload,
} from '../channel-form'
import { getChannelConfigurationSection } from '../channel-configuration'
import { channelSchema } from '../../types'

function makeChannel(setting: string) {
  return channelSchema.parse({
    id: 1,
    name: 'quota cap channel',
    key: '',
    type: 24,
    status: 1,
    created_time: 0,
    test_time: 0,
    response_time: 0,
    balance_updated_time: 0,
    setting,
  })
}

const validFormValues = (overrides: Record<string, unknown> = {}) => ({
  ...CHANNEL_FORM_DEFAULT_VALUES,
  name: 'quota cap channel',
  type: 24,
  models: 'gemini-4-neon',
  status: 1,
  ...overrides,
})

describe('channel spending quota cap settings', () => {
  test('unset or zero values are omitted from setting JSON', () => {
    const setting = JSON.parse(buildSettingJSON(CHANNEL_FORM_DEFAULT_VALUES))
    expect(setting).not.toHaveProperty('max_quota_usd')
    expect(setting).not.toHaveProperty('monthly_quota_usd')
    expect(setting).not.toHaveProperty('quota_reset_day')

    const zeroed = JSON.parse(
      buildSettingJSON({
        ...CHANNEL_FORM_DEFAULT_VALUES,
        max_quota_usd: 0,
        monthly_quota_usd: 0,
        quota_reset_day: 0,
      })
    )
    expect(zeroed).not.toHaveProperty('max_quota_usd')
    expect(zeroed).not.toHaveProperty('monthly_quota_usd')
    expect(zeroed).not.toHaveProperty('quota_reset_day')
  })

  test('configured USD caps and reset day survive round trip', () => {
    const channel = makeChannel(
      JSON.stringify({
        max_quota_usd: 250.5,
        monthly_quota_usd: 90,
        quota_reset_day: 26,
      })
    )
    const values = transformChannelToFormDefaults(channel)
    expect(values.max_quota_usd).toBe(250.5)
    expect(values.monthly_quota_usd).toBe(90)
    expect(values.quota_reset_day).toBe(26)

    const payload = transformFormDataToUpdatePayload(values, channel.id)
    assert(typeof payload.setting === 'string')
    const roundTripped = JSON.parse(payload.setting)
    expect(roundTripped.max_quota_usd).toBe(250.5)
    expect(roundTripped.monthly_quota_usd).toBe(90)
    expect(roundTripped.quota_reset_day).toBe(26)
  })

  test('validates USD bounds and reset day [1, 28]', () => {
    expect(
      channelFormSchema.safeParse(
        validFormValues({ max_quota_usd: 90.5, monthly_quota_usd: 90, quota_reset_day: 26 })
      ).success
    ).toBe(true)
    expect(
      channelFormSchema.safeParse(validFormValues({ quota_reset_day: 0 })).success
    ).toBe(true)
    expect(
      channelFormSchema.safeParse(validFormValues({ max_quota_usd: -1 })).success
    ).toBe(false)
    expect(
      channelFormSchema.safeParse(validFormValues({ monthly_quota_usd: 1_000_001 })).success
    ).toBe(false)
    expect(
      channelFormSchema.safeParse(validFormValues({ quota_reset_day: 29 })).success
    ).toBe(false)
    expect(
      channelFormSchema.safeParse(validFormValues({ quota_reset_day: 1.5 })).success
    ).toBe(false)
  })

  test('fields belong to routing configuration section', () => {
    expect(getChannelConfigurationSection('max_quota_usd')).toBe('routing')
    expect(getChannelConfigurationSection('monthly_quota_usd')).toBe('routing')
    expect(getChannelConfigurationSection('quota_reset_day')).toBe('routing')
  })
})
